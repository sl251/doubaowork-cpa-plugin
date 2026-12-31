package main

import (
	"bytes"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const chatCompletionPath = "/chat/completion"

type credentialGate struct {
	changed         chan struct{}
	active, waiting int
}

var (
	gateMu sync.Mutex
	gates  = map[string]*credentialGate{}
)

func hostContextDone(callbackID string, call func(string, any, any) error) bool {
	var out pluginapi.HostContextDoneResponse
	err := call(pluginabi.MethodHostContextDone, pluginapi.HostContextDoneRequest{HostCallbackID: callbackID}, &out)
	if err != nil {
		return false
	}
	return out.Done
}

func acquire(id string, sender httpSender) (func(), error) {
	var canceled func() bool
	if host, ok := sender.(cpaSender); ok && host.callbackID != "" {
		canceled = func() bool {
			return hostContextDone(host.callbackID, hostRPC)
		}
	}
	return acquireSlot(id, time.Duration(getConfig().QueueTimeoutSec)*time.Second, canceled)
}

// Waiters hold a reference while probing the host outside gateMu. A release
// closes the current generation's channel so no waiter can miss a wake-up.
func acquireSlot(id string, timeout time.Duration, canceled func() bool) (func(), error) {
	deadline := time.Now().Add(timeout)
	gateMu.Lock()
	g := gates[id]
	if g == nil {
		g = &credentialGate{changed: make(chan struct{})}
		gates[id] = g
	}
	g.waiting++
	prune := func() {
		if g.active == 0 && g.waiting == 0 {
			delete(gates, id)
		}
	}
	for {
		gateMu.Unlock()
		done := canceled != nil && canceled()
		gateMu.Lock()
		left := time.Until(deadline)
		if done || left <= 0 {
			g.waiting--
			prune()
			gateMu.Unlock()
			if done {
				return nil, pluginabi.NewError(pluginabi.ErrorCodeRequestScoped, "request canceled before admission", 499)
			}
			e := pluginabi.NewError(pluginabi.ErrorCodeRequestScoped, "queue_timeout: account chat slot unavailable", http.StatusServiceUnavailable)
			e.RetryAfterSeconds = 2
			return nil, e
		}
		if g.active < getConfig().MaxConcurrency {
			break
		}
		changed := g.changed
		gateMu.Unlock()
		timer := time.NewTimer(min(left, 250*time.Millisecond))
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
		}
		gateMu.Lock()
	}
	g.waiting--
	g.active++
	gateMu.Unlock()
	return sync.OnceFunc(func() {
		gateMu.Lock()
		defer gateMu.Unlock()
		g.active--
		if g.waiting > 0 {
			close(g.changed)
			g.changed = make(chan struct{})
		}
		prune()
	}), nil
}

type requestPlan struct {
	Chat        parsedChatRequest
	Model       doubaoModel
	ModelName   string
	EffortLevel int
	Credential  credential
	AuthKey     string
	Turn        *workTurn
	epoch       uint64
}

func prepareRequest(req pluginapi.ExecutorRequest, sender httpSender) (requestPlan, error) {
	var plan requestPlan
	conversations.Lock()
	epoch := conversations.epoch
	conversations.Unlock()
	c, err := readCredential(req.StorageJSON)
	if err != nil {
		return plan, pluginabi.NewError("invalid_auth", "invalid Doubao Work credential", http.StatusUnauthorized)
	}
	if disabledJSON(req.StorageJSON) {
		return plan, pluginabi.NewError("disabled", "credential disabled", 403)
	}
	if err := guardQuota(c); err != nil {
		return plan, err
	}
	modelName := trimModelPrefix(req.Model)
	if modelName == "" {
		return plan, pluginabi.NewError("invalid_request", "model is required", http.StatusBadRequest)
	}
	chat, err := parseChatRequest(req.Payload)
	if err != nil {
		return plan, pluginabi.NewError("invalid_request", err.Error(), http.StatusBadRequest)
	}
	if err := validateWorkContext(req, chat); err != nil {
		return plan, err
	}
	m, err := findModel(sender, c, modelName)
	if err != nil {
		return plan, err
	}
	effort := chat.ReasoningEffort
	if effort == "" {
		effort = policySnapshot().effort(accountKey(c.UID), m)
	}
	_, level, err := selectEffort(m, effort)
	if err != nil {
		return plan, pluginabi.NewError("invalid_request", err.Error(), http.StatusBadRequest)
	}
	return requestPlan{
		Chat:        chat,
		Model:       m,
		ModelName:   modelName,
		EffortLevel: level,
		Credential:  c,
		AuthKey:     c.UID,
		Turn:        newWorkTurn(chat),
		epoch:       epoch,
	}, nil
}

func (p requestPlan) httpRequest() (pluginapi.HTTPRequest, error) {
	if !p.Turn.active() {
		return pluginapi.HTTPRequest{}, storageFailure()
	}
	now := nowFunc()
	body, err := buildUpstreamBody(p.Credential, p.Chat, p.Model, p.EffortLevel, now.UnixMilli(), p.Turn)
	if err != nil {
		return pluginapi.HTTPRequest{}, pluginabi.NewError("invalid_request", err.Error(), http.StatusBadRequest)
	}
	endpoint := webHost + chatCompletionPath + "?" + p.Credential.webQueryParams().Encode()
	extra := map[string]string{
		"Content-Type":  "application/json",
		"Accept":        "text/event-stream",
		"Last-Event-Id": "undefined",
	}
	if csrf := p.Credential.csrfToken(); csrf != "" {
		extra["X-Tt-Passport-Csrf-Token"] = csrf
	}
	headers := p.Credential.webHeaders(endpoint, extra, now)
	return pluginapi.HTTPRequest{
		Method:  "POST",
		URL:     endpoint,
		Headers: headers,
		Body:    body,
	}, nil
}

// Acquire both the account limit and the conversation lease.
func beginRequest(req pluginapi.ExecutorRequest, sender httpSender) (requestPlan, func(), error) {
	plan, err := prepareRequest(req, sender)
	if err != nil {
		return requestPlan{}, nil, err
	}
	release, err := acquire(plan.AuthKey, sender)
	if err != nil {
		return requestPlan{}, nil, err
	}
	if err = guardQuota(plan.Credential); err == nil {
		err = plan.bind(req)
	}
	if err != nil {
		release()
		return requestPlan{}, nil, err
	}
	return plan, func() { plan.Turn.release(); release() }, nil
}

// execute serves one non-streaming OpenAI chat completion.
func execute(req pluginapi.ExecutorRequest, sender httpSender) (pluginapi.ExecutorResponse, error) {
	if getConfig().NativeTools {
		return executeNative(req, sender)
	}
	plan, release, err := beginRequest(req, sender)
	if err != nil {
		return pluginapi.ExecutorResponse{}, err
	}
	defer release()
	if err := ensureWebSession(sender, plan.Credential, nowFunc()); err != nil {
		return pluginapi.ExecutorResponse{}, err
	}
	httpReq, err := plan.httpRequest()
	if err != nil {
		return pluginapi.ExecutorResponse{}, err
	}
	resp, err := sender.Do(httpReq)
	if err != nil {
		return pluginapi.ExecutorResponse{}, pluginabi.NewError("transport_error", "Doubao Work upstream transport failed", http.StatusServiceUnavailable)
	}
	absorbWebSessionHeaders(plan.Credential.UID, resp.Headers)
	contentType := strings.ToLower(resp.Headers.Get("Content-Type"))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || (!strings.Contains(contentType, "text/event-stream") && !bytes.Contains(resp.Body, []byte("data:"))) {
		f := classifyUpstream(resp.StatusCode, resp.Headers, resp.Body)
		observeChatFailure(plan.Credential.UID, f)
		return pluginapi.ExecutorResponse{}, decisionError(f)
	}

	parser := newDoubaoEvents()
	parser.turn = plan.Turn
	events := append(parser.feed(resp.Body), parser.flush()...)

	var content strings.Builder
	var reasoning strings.Builder
	for _, ev := range events {
		if ev.Err != nil {
			observeChatFailure(plan.Credential.UID, ev.Err)
			return pluginapi.ExecutorResponse{}, decisionError(ev.Err)
		}
		content.WriteString(ev.Content)
		reasoning.WriteString(ev.Reasoning)
	}
	if !parser.finished {
		return pluginapi.ExecutorResponse{}, truncated()
	}
	if !parser.produced || strings.TrimSpace(content.String()) == "" {
		return pluginapi.ExecutorResponse{}, pluginabi.NewError("empty_stream", "Doubao Work returned no reply content", http.StatusBadGateway)
	}
	payload, failure := buildCompletionResponse(plan.ModelName, plan.Chat, content.String(), reasoning.String(), nil)
	if failure != nil {
		return pluginapi.ExecutorResponse{}, decisionError(failure)
	}
	if err := plan.commit(parser, content.String()); err != nil {
		return pluginapi.ExecutorResponse{}, err
	}
	return pluginapi.ExecutorResponse{
		Payload: payload,
		Headers: http.Header{"Content-Type": {"application/json"}},
		Metadata: map[string]any{
			"upstream_model": plan.Model.Key,
		},
	}, nil
}

type hostStreamResponse struct {
	StatusCode int         `json:"status_code"`
	Headers    http.Header `json:"headers"`
	StreamID   string      `json:"stream_id"`
}

type hostReadResponse struct {
	Payload []byte `json:"payload"`
	Error   string `json:"error"`
	Done    bool   `json:"done"`
}

func readHostStream(id string) (hostReadResponse, error) {
	var r hostReadResponse
	if err := hostRPC("host.http.stream_read", map[string]any{"stream_id": id}, &r); err != nil {
		return r, errors.New("upstream stream read failed")
	}
	if r.Error != "" {
		return r, errors.New("upstream stream failed")
	}
	return r, nil
}

func closeHostStream(id string) {
	_ = hostRPC("host.http.stream_close", map[string]any{"stream_id": id}, nil)
}

func emitStreamChunk(id string, payload []byte) error {
	return hostRPC("host.stream.emit", map[string]any{"stream_id": id, "payload": payload}, nil)
}

func closeStream(id, message string) {
	_ = hostRPC("host.stream.close", map[string]any{"stream_id": id, "error": message}, nil)
}

func closeStreamWithError(id, message string, err error) {
	var detail *pluginabi.Error
	_ = errors.As(executorFailClosed(err), &detail)
	if detail == nil {
		closeStream(id, message)
		return
	}
	_ = hostRPC("host.stream.close", map[string]any{"stream_id": id, "error": message, "error_detail": detail}, nil)
}

type streamInput struct {
	read  func(string) (hostReadResponse, error)
	close func(string)
}

func (in streamInput) readWholeStream(id string) ([]byte, error) {
	defer in.close(id)
	var out []byte
	for {
		r, err := in.read(id)
		if err != nil {
			return nil, err
		}
		out = append(out, r.Payload...)
		if len(out) > 1<<20 {
			return nil, errors.New("upstream error body too large")
		}
		if r.Done {
			return out, nil
		}
	}
}

// Streaming seams overridden in unit tests.
var (
	hostInput      = streamInput{read: readHostStream, close: closeHostStream}
	openHTTPStream = openUpstreamStream
)

func openUpstreamStream(plan requestPlan, callbackID string) (hostStreamResponse, error) {
	var response hostStreamResponse
	httpReq, err := plan.httpRequest()
	if err != nil {
		return response, err
	}
	err = hostRPC("host.http.do_stream", map[string]any{"host_callback_id": callbackID, "request": httpReq}, &response)
	return response, err
}

// Each downstream request owns its callbacks, including continuations
// sharing a persistent native session. Only its writer calls them.
type streamOutput struct {
	emit     func(string, []byte) error
	close    func(string, string)
	closeErr func(string, string, error)
}

type streamPump struct {
	input  streamInput
	output streamOutput
	source string
	target string
	plan   requestPlan
	parser *doubaoEvents
	writer *streamAnswer
}

func (p *streamPump) deliver(events []doubaoEvent) bool {
	for _, ev := range events {
		if ev.Err != nil {
			observeChatFailure(p.plan.Credential.UID, ev.Err)
			p.output.closeErr(p.target, ev.Err.Message, decisionError(ev.Err))
			return false
		}
		for _, frame := range p.writer.frames(ev) {
			if p.output.emit(p.target, frame) != nil {
				p.output.close(p.target, "client stream closed")
				return false
			}
		}
	}
	return true
}

func (p *streamPump) finish() {
	if !p.deliver(p.parser.flush()) {
		return
	}
	if !p.parser.finished || !p.parser.produced {
		e := truncated()
		p.output.closeErr(p.target, e.Error(), e)
		return
	}
	frames, failure := p.writer.finishFrames()
	if failure != nil {
		p.output.closeErr(p.target, failure.Message, decisionError(failure))
		return
	}
	for _, frame := range frames {
		if p.output.emit(p.target, frame) != nil {
			p.output.close(p.target, "client stream closed")
			return
		}
	}
	if err := p.plan.commit(p.parser, p.writer.totalOut.String()); err != nil {
		p.output.closeErr(p.target, err.Error(), err)
		return
	}
	p.output.close(p.target, "")
}

func (p *streamPump) run() {
	for {
		r, err := p.input.read(p.source)
		if err != nil {
			p.output.closeErr(p.target, "Doubao Work stream failed", truncated())
			return
		}
		if !p.deliver(p.parser.feed(r.Payload)) {
			return
		}
		if r.Done {
			p.finish()
			return
		}
	}
}

// executeStream opens the upstream SSE stream, peeks initial frames so gateway
// errors (401/403/429) surface with their real HTTP status before committing
// a 200 stream, then pumps frames asynchronously.
func executeStream(req pluginapi.ExecutorRequest, callbackID, streamID string, sender httpSender) (map[string]any, error) {
	return executeStreamWithOutput(req, callbackID, streamID, sender, streamOutput{
		emit: emitStreamChunk, close: closeStream, closeErr: closeStreamWithError,
	})
}

func executeStreamWithOutput(req pluginapi.ExecutorRequest, callbackID, streamID string, sender httpSender, output streamOutput) (map[string]any, error) {
	if streamID == "" {
		return nil, pluginabi.NewError("invalid_request", "stream ID required", http.StatusBadRequest)
	}
	if getConfig().NativeTools {
		return executeNativeStream(req, streamID, sender, output)
	}
	plan, release, err := beginRequest(req, sender)
	if err != nil {
		return nil, err
	}
	if err := ensureWebSession(sender, plan.Credential, nowFunc()); err != nil {
		release()
		return nil, err
	}
	response, err := openHTTPStream(plan, callbackID)
	if err != nil {
		release()
		return nil, pluginabi.NewError("transport_error", "Doubao Work upstream stream failed", http.StatusServiceUnavailable)
	}
	absorbWebSessionHeaders(plan.Credential.UID, response.Headers)
	if response.StreamID == "" {
		release()
		return nil, pluginabi.NewError("transport_error", "Doubao Work upstream stream unavailable", http.StatusServiceUnavailable)
	}
	input := hostInput
	contentType := strings.ToLower(response.Headers.Get("Content-Type"))
	if response.StatusCode < 200 || response.StatusCode >= 300 || strings.Contains(contentType, "application/json") {
		raw, readErr := input.readWholeStream(response.StreamID)
		defer release()
		if readErr != nil {
			return nil, pluginabi.NewError("transport_error", "Doubao Work upstream stream failed", http.StatusServiceUnavailable)
		}
		f := classifyUpstream(response.StatusCode, response.Headers, raw)
		observeChatFailure(plan.Credential.UID, f)
		return nil, decisionError(f)
	}

	parser := newDoubaoEvents()
	parser.turn = plan.Turn
	writer := newStreamAnswer(plan.ModelName, plan.Chat)

	var pending []doubaoEvent
	sourceDone := false
	hasContentOrErr := false
	for attempt := 0; attempt < 16 && !hasContentOrErr; attempt++ {
		r, readErr := input.read(response.StreamID)
		if readErr != nil {
			input.close(response.StreamID)
			release()
			return nil, pluginabi.NewError("transport_error", "Doubao Work upstream stream failed", http.StatusServiceUnavailable)
		}
		pending = append(pending, parser.feed(r.Payload)...)
		for _, ev := range pending {
			if ev.Err != nil || ev.Content != "" || ev.Reasoning != "" || ev.Done {
				hasContentOrErr = true
				break
			}
		}
		if r.Done {
			pending = append(pending, parser.flush()...)
			sourceDone = true
			break
		}
	}
	for _, ev := range pending {
		if ev.Err != nil {
			input.close(response.StreamID)
			observeChatFailure(plan.Credential.UID, ev.Err)
			release()
			return nil, decisionError(ev.Err)
		}
	}

	pump := &streamPump{
		input:  input,
		output: output,
		source: response.StreamID,
		target: streamID,
		plan:   plan,
		parser: parser,
		writer: writer,
	}
	go func() {
		defer release()
		defer pump.input.close(pump.source)
		if !pump.deliver(pending) {
			return
		}
		if sourceDone {
			pump.finish()
			return
		}
		pump.run()
	}()

	headers := http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}}
	return map[string]any{"headers": headers}, nil
}

// countTokens is not supported: Doubao Work exposes no verified token-count endpoint.
func countTokens() (pluginapi.ExecutorResponse, error) {
	return pluginapi.ExecutorResponse{}, pluginabi.NewError("not_supported", "Doubao Work does not provide a verified token-count endpoint", http.StatusNotImplemented)
}
func truncated() error {
	return pluginabi.NewError(pluginabi.ErrorCodeStreamTruncated, "Doubao Work ended without a complete reply", 502)
}
