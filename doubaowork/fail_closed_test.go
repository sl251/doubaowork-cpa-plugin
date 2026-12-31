package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestToolFeedbackHasOneSubmissionOnAmbiguousFailure(t *testing.T) {
	for _, failure := range []string{"transport", "bad_receipt", "missing_status", "server_error", "denied"} {
		t.Run(failure, func(t *testing.T) {
			testStore(t)
			c := testCredential()
			calls := 0
			sender := fakeSender(func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
				if r.Method != "POST" || !strings.Contains(r.URL, toolLocalUploadPath) {
					t.Fatal("unexpected request")
				}
				calls++
				switch failure {
				case "transport":
					return pluginapi.HTTPResponse{}, errors.New("response lost after submission")
				case "bad_receipt":
					return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte("not JSON")}, nil
				case "missing_status":
					return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(`{}`)}, nil
				case "denied":
					return pluginapi.HTTPResponse{StatusCode: 403, Body: []byte(`{"code":710022004}`)}, nil
				default:
					return pluginapi.HTTPResponse{StatusCode: 502, Body: []byte(`{}`)}, nil
				}
			})
			err := uploadNativeConnectorResult(sender, c, "fixture", "fixture-call", "{}", "result", false)
			if err == nil || calls != 1 {
				t.Fatalf("unexpected repeat: calls=%d err=%v", calls, err)
			}
			if failure == "denied" {
				if statusOf(err) != 403 || guardSession(c) == nil {
					t.Fatalf("denial not enforced: %v", err)
				}
			} else if statusOf(err) != 409 {
				t.Fatalf("unknown outcome=%v", err)
			}
		})
	}
}

func TestLateSideHeaderFailureStopsCompletion(t *testing.T) {
	env := newMockNativeEnv(t)
	c := testCredential()
	raw, _ := json.Marshal(c)
	release := make(chan struct{})
	env.onHTTP = func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		if strings.Contains(r.URL, connectorListPath) {
			return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"data":{"items":[{"connector_id":"5500112233","name":"CPA Tool Bridge","enabled":true,"skill_type":1}],"has_more":false}}`)}, nil
		}
		return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(`{"code":0,"data":{}}`)}, nil
	}
	env.onOpen = func(r pluginapi.HTTPRequest, pipe *mockStreamPipe) (int, http.Header) {
		if strings.Contains(r.URL, toolLocalStreamPath) {
			<-release // arrival after the initial side-header wait
			pipe.send(`{"code":710022004}`)
			pipe.end()
			return 403, http.Header{"Content-Type": {"application/json"}}
		}
		if strings.Contains(r.URL, chatCompletionPath) {
			close(release)
			return 200, http.Header{"Content-Type": {"text/event-stream"}}
		}
		t.Error("unexpected stream")
		return 500, http.Header{}
	}
	payload := []byte(`{"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":"test"}]}`)
	_, err := execute(pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto", Payload: payload}, env.sender())
	if statusOf(err) != 403 || guardSession(c) == nil {
		t.Fatalf("late side error not propagated: %v", err)
	}
	// Close runs independently of the waiting consumer; join the observable
	// stream state rather than assuming request return means close callbacks finished.
	until := time.Now().Add(time.Second)
	for {
		env.mu.Lock()
		done := len(env.closedIDs) == len(env.pipes)
		env.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(until) {
			t.Fatal("side/completion stream leaked")
		}
		time.Sleep(time.Millisecond)
	}
	env.assertAllStreamsClosed()
	nativeSessions.Lock()
	remaining := len(nativeSessions.all) + len(nativeSessions.byCallID)
	nativeSessions.Unlock()
	if remaining != 0 {
		t.Fatalf("session leak: %d", remaining)
	}
}

func TestSideReadFailureAndCompletedEOF(t *testing.T) {
	for _, completed := range []bool{false, true} {
		t.Run(fmt.Sprint(completed), func(t *testing.T) {
			testStore(t)
			s := newLiveToolSession(testCredential(), "fixture", nativeBuildResult{}, parsedChatRequest{}, time.Second)
			s.parser.finished = completed
			s.input = streamInput{
				read:  func(string) (hostReadResponse, error) { return hostReadResponse{Done: true}, nil },
				close: func(string) {},
			}
			s.pumpSideChannel("fixture")
			if completed && s.sideError() != nil {
				t.Fatal("EOF after completion turned success into error")
			}
			if !completed && statusOf(s.sideError()) != 502 {
				t.Fatal("premature EOF did not terminate")
			}
			s.close()
		})
	}
}

func TestPendingFeedbackCannotGrantCleanupOrCursor(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commit    bool
		continued bool
	}{
		{name: "fresh_close"},
		{name: "fresh_cursor", commit: true},
		{name: "leased_cursor", commit: true, continued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := testStore(t)
			if err := configure([]byte("state_dir: " + dir + "\nnative_tools: true\n")); err != nil {
				t.Fatal(err)
			}
			c := testCredential()
			build := nativeBuildResult{localConvID: "local_fixture", autoDelete: true, reuse: tc.commit}
			if tc.continued {
				build = nativeBuildResult{priorCursor: workCursor{"99", "11", 1}, reuse: true, owned: true,
					cleanup: nativeCleanup{c.UID, "99", "local_fixture", "fixture", nowFunc(), nowFunc()}}
			}
			s := newLiveToolSession(c, "fixture", build, parsedChatRequest{}, time.Second)
			entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			requests := 0
			sender := fakeSender(func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
				if r.Method != "POST" || !strings.Contains(r.URL, toolLocalUploadPath) {
					return pluginapi.HTTPResponse{}, errors.New("wrong synthetic endpoint")
				}
				requests++
				close(entered)
				<-release // upstream accepted the POST, but has not returned a receipt
				return pluginapi.HTTPResponse{}, errors.New("receipt lost")
			})
			go func() {
				defer close(done)
				s.sendFeedback(func() error {
					return uploadNativeConnectorResult(sender, c, "fixture", "fixture-call", "{}", "result", false)
				})
			}()
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
				<-done
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("feedback POST did not begin")
			}
			// Independent completion consumer reaches terminal state and can
			// actually persist a cursor and/or close before the POST returns.
			s.mu.Lock()
			s.parser.finished, s.parser.acknowledged = true, true
			s.parser.cursor = workCursor{"99", "11", 2}
			s.parser.ackLocalID = "local_fixture"
			s.mu.Unlock()
			if tc.commit {
				s.commitHistory([]normalizedMessage{{Role: "user", Content: "fixture"}}, s.sysDigest, "done")
			}
			s.close()
			assertRetained := func() {
				t.Helper()
				nativeSessions.Lock()
				cursors, pending := len(nativeSessions.history), len(nativeSessions.pending)
				nativeSessions.Unlock()
				flushNativeState()
				if cursors != 0 || pending != 0 || len(readStateList[diskCursor](dir, cursorFile)) != 0 || len(readStateList[nativeCleanup](dir, cleanupFile)) != 0 {
					t.Fatal("in-flight feedback leaked cursor or deletion authority")
				}
			}
			assertRetained()
			close(release)
			<-done
			assertRetained()
			if statusOf(s.sideError()) != 409 || s.autoDelete || s.owned || s.feedbackPending != 0 || requests != 1 {
				t.Fatal("late receipt failure did not preserve remote state")
			}
			s.sendFeedback(func() error {
				t.Fatal("terminal session admitted a new feedback POST")
				return nil
			})
		})
	}
}

func TestConfirmedFeedbackKeepsNormalCleanup(t *testing.T) {
	dir := testStore(t)
	if err := configure([]byte("state_dir: " + dir + "\nnative_tools: true\n")); err != nil {
		t.Fatal(err)
	}
	c := testCredential()
	s := newLiveToolSession(c, "fixture", nativeBuildResult{localConvID: "local_confirmed", autoDelete: true}, parsedChatRequest{}, time.Second)
	s.sendFeedback(func() error { return nil })
	s.parser.finished, s.parser.acknowledged = true, true
	s.parser.cursor = workCursor{"99", "11", 2}
	s.parser.ackLocalID = "local_confirmed"
	s.close()
	nativeSessions.Lock()
	_, queued := nativeSessions.pending[remoteConversation{c.UID, "99"}]
	nativeSessions.Unlock()
	if !queued {
		t.Fatal("confirmed feedback incorrectly revoked normal cleanup")
	}
}
