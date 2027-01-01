package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lightchain/pkg/publicresp"
	"github.com/lightchain/worker/internal/metrics"
	"github.com/lightchain/worker/internal/ollama"
)

// abandoningChain is a chain client with the prior-job listing and
// JobRegistry.abandonJob; every abandoned job id lands on abandoned.
type abandoningChain struct {
	listingChainClient
	abandoned chan uint64
}

func (c *abandoningChain) AbandonJob(_ context.Context, jobID uint64) error {
	c.abandoned <- jobID
	return nil
}

// publicSession is one public-output session on a fake chain. Its jobs are
// served one after the other by one handler, as sortition hands them over:
// each prompt blob is encrypted with the session key, each answer blob is
// whatever the worker submitted (R in plaintext), and the jobs listed for a
// job's history are the session's earlier ones.
type publicSession struct {
	t       *testing.T
	handler *JobHandler
	chain   *abandoningChain
	pub     *recordingPublisher
	modelID string
	key     []byte

	mu        sync.Mutex
	blobs     map[common.Hash][]byte
	jobs      map[uint64]*sessionJob
	current   uint64
	completed map[uint64][32]byte
	chats     [][]ollama.ChatMessage
	generates int
}

type sessionJob struct {
	prompt, answer common.Hash
	submitBlock    uint64
	answerBlock    uint64
}

func newPublicSession(t *testing.T) *publicSession {
	t.Helper()
	s := &publicSession{
		t:         t,
		pub:       &recordingPublisher{},
		modelID:   common.Bytes2Hex(crypto.Keccak256Hash([]byte("llama3-8b")).Bytes()),
		key:       testSessionKey(t),
		blobs:     map[common.Hash][]byte{},
		jobs:      map[uint64]*sessionJob{},
		completed: map[uint64][32]byte{},
	}
	ecdhKey := testECDHKey(t)
	encSessionKey := encryptSessionKeyForWorker(t, s.key, ecdhKey)

	s.chain = &abandoningChain{
		abandoned: make(chan uint64, 16),
		listingChainClient: listingChainClient{
			mockChainClient: mockChainClient{
				ackJobFn: func(context.Context, uint64) error { return nil },
				completeJobFn: func(_ context.Context, jobID uint64, _ [32]byte, h [32]byte) error {
					s.mu.Lock()
					defer s.mu.Unlock()
					s.completed[jobID] = h
					return nil
				},
				getEncWorkerKeyFn: func(context.Context, uint64) ([]byte, error) { return encSessionKey, nil },
				getJobBlobInfoFn: func(_ context.Context, jobID uint64) (common.Hash, common.Hash, uint64, uint64, error) {
					s.mu.Lock()
					defer s.mu.Unlock()
					j, ok := s.jobs[jobID]
					if !ok {
						return common.Hash{}, common.Hash{}, 0, 0, fmt.Errorf("no job %d", jobID)
					}
					return j.prompt, j.answer, j.submitBlock, j.answerBlock, nil
				},
			},
			listFn: func(context.Context, uint64, uint64, uint64) ([]uint64, error) {
				s.mu.Lock()
				defer s.mu.Unlock()
				ids := make([]uint64, 0, len(s.jobs))
				for id := range s.jobs {
					ids = append(ids, id)
				}
				return ids, nil
			},
		},
	}
	fetcher := &mockBlobFetcher{fetchFn: func(_ context.Context, h common.Hash, _ uint64) ([]byte, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		b, ok := s.blobs[h]
		if !ok {
			return nil, fmt.Errorf("no blob %s", h)
		}
		return b, nil
	}}
	// The answer blob lands on the job being served, mined one block after
	// its submit block: on chain before the session's next job.
	submitter := &mockBlobSubmitter{submitFn: func(_ context.Context, data []byte) ([][32]byte, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		h := crypto.Keccak256Hash(data)
		s.blobs[h] = append([]byte(nil), data...)
		j := s.jobs[s.current]
		j.answer, j.answerBlock = h, j.submitBlock+1
		return [][32]byte{h}, nil
	}}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model    string               `json:"model"`
			Messages []ollama.ChatMessage `json:"messages"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		s.mu.Lock()
		n := s.current
		s.mu.Unlock()
		answer := fmt.Sprintf("answer %d", n)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/generate":
			s.mu.Lock()
			s.generates++
			s.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"model": body.Model, "response": answer, "done": true})
		case "/api/chat":
			s.mu.Lock()
			s.chats = append(s.chats, body.Messages)
			s.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": body.Model, "message": map[string]string{"role": "assistant", "content": answer}, "done": true,
			})
		default:
			t.Errorf("unexpected engine call %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	client := ollama.NewOllamaClientWithOptions(srv.URL, 5*time.Second, ollama.ClientOptions{NumPredict: 1024, NumCtx: 8192})

	s.handler = NewJobHandler(
		s.chain, fetcher, submitter, newMockKeyStore(), client,
		nil, testSigningKey(t), ecdhKey, &atomic.Int32{},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		HandlerConfig{
			AckTxTimeout:        5 * time.Second,
			BlobTxTimeout:       60 * time.Second,
			ModelIDToName:       map[string]string{s.modelID: "llama3-8b"},
			PublicOutput:        true,
			PublicMaxNumCtx:     8192,
			PublicMaxNumPredict: 1024,
		},
		s.pub, nil, testMetrics(t), metrics.DeliveryAsynq, nil,
	)
	s.handler.SetPriorJobLister(s.chain)
	s.handler.SetAbandonFailedJobs(true)
	return s
}

// submit puts job id on chain with a public-output prompt in text, as a
// consumer API session sends it, and returns the payload sortition builds.
func (s *publicSession) submit(id uint64, question string) JobPayload {
	s.t.Helper()
	envelope := `{"v":4,"text":"` + question + `","output":"public","params":{"numCtx":2048,"numPredict":64},"salt":"` + publicSalt + `"}`
	promptHash := common.Hash{0xaa, byte(id)}
	s.mu.Lock()
	s.blobs[promptHash] = encryptBlob(s.t, s.key, envelope)
	s.jobs[id] = &sessionJob{prompt: promptHash, submitBlock: 100 * id}
	s.current = id
	s.mu.Unlock()
	p := testPayload(s.t)
	p.JobID, p.ModelID, p.PromptBlobHash, p.BlockNumber = id, s.modelID, promptHash, 100*id
	p.CorrelationID = fmt.Sprintf("1-%d", id)
	return p
}

// Regression (testnet jobs 4341-4349): in a public-output session whose
// prompts are in text, job 1 completed and every later job was acked and
// never completed. Building a later job's history decrypted the earlier
// answers, but a public-output answer blob is R in plaintext. Every job of
// such a session must complete, each on the conversation so far, with the
// earlier answers read out of their R.
func TestHandleJobPayload_PublicOutputSessionWithTextPromptsServesEveryJob(t *testing.T) {
	t.Parallel()
	s := newPublicSession(t)

	const jobs = 4
	for id := uint64(1); id <= jobs; id++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := s.handler.HandleJobPayload(ctx, s.submit(id, fmt.Sprintf("question %d", id)))
		cancel()
		require.NoError(t, err, "job %d of the session", id)
	}

	require.Len(t, s.completed, jobs, "every job completes on chain")
	for id := uint64(1); id <= jobs; id++ {
		r, err := publicresp.Decode(s.blobs[s.jobs[id].answer])
		require.NoError(t, err, "job %d committed R", id)
		require.NotNil(t, r.Answer)
		assert.Equal(t, fmt.Sprintf("answer %d", id), *r.Answer)
		assert.Equal(t, crypto.Keccak256Hash(s.blobs[s.jobs[id].answer]), common.Hash(s.completed[id]))
	}
	assert.Equal(t, 1, s.generates, "only the first job has no history")
	require.Len(t, s.chats, jobs-1)
	last := s.chats[len(s.chats)-1]
	want := []ollama.ChatMessage{}
	for id := 1; id < jobs; id++ {
		want = append(want,
			ollama.ChatMessage{Role: "user", Content: fmt.Sprintf("question %d", id)},
			ollama.ChatMessage{Role: "assistant", Content: fmt.Sprintf("answer %d", id)},
		)
	}
	want = append(want, ollama.ChatMessage{Role: "user", Content: fmt.Sprintf("question %d", jobs)})
	assert.Equal(t, want, last, "the last job runs on the whole conversation, earlier answers from R")
	select {
	case id := <-s.chain.abandoned:
		t.Fatalf("job %d was abandoned", id)
	default:
	}
}

// A history the worker cannot build fails the job at once, without serving
// it, and hands it back on chain with abandonJob: a failed job left
// Acknowledged holds an in-flight slot and the consumer's fee until the
// keeper settles it, which was what the testnet stall looked like from
// outside.
func TestHandleJobPayload_UnreadableHistoryFailsFastAndAbandonsTheJob(t *testing.T) {
	t.Parallel()
	s := newPublicSession(t)
	s.submit(1, "question 1")
	s.mu.Lock()
	garbage := common.Hash{0xbb, 1}
	s.blobs[garbage] = []byte("neither R nor ciphertext")
	s.jobs[1].answer, s.jobs[1].answerBlock = garbage, 101
	s.mu.Unlock()

	start := time.Now()
	err := s.handler.HandleJobPayload(context.Background(), s.submit(2, "question 2"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "build history")
	assert.True(t, errors.Is(err, asynq.SkipRetry), "an unreadable blob reads the same on every attempt: %v", err)
	assert.Less(t, time.Since(start), 5*time.Second, "fails fast")
	assert.Empty(t, s.completed)
	assert.Zero(t, s.generates+len(s.chats), "never served without its history")
	assert.Equal(t, 1, s.pub.errorFrames, "the consumer is told")
	select {
	case id := <-s.chain.abandoned:
		assert.Equal(t, uint64(2), id)
	case <-time.After(5 * time.Second):
		t.Fatal("the failed job was not abandoned on chain")
	}
}
