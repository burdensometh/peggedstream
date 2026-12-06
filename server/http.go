package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"peggedstream/domain"
	"peggedstream/publish"
	"peggedstream/runtime"
)

type API struct {
	runtime *runtime.Runtime
	mux     *http.ServeMux
}

func New(rt *runtime.Runtime) *API {
	api := &API{runtime: rt, mux: http.NewServeMux()}
	api.routes()
	return api
}
func (a *API) Handler() http.Handler { return requestLimit(a.mux, 2<<20) }

func (a *API) routes() {
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	a.mux.HandleFunc("POST /v1/records", a.ingest)
	a.mux.HandleFunc("POST /v1/frontiers", a.applyFrontier)
	a.mux.HandleFunc("POST /v1/consumers/open", a.openConsumer)
	a.mux.HandleFunc("GET /v1/consumers/{name}/poll", a.poll)
	a.mux.HandleFunc("POST /v1/consumers/{name}/ack", a.ack)
	a.mux.HandleFunc("POST /v1/checkpoints", a.checkpoint)
	a.mux.HandleFunc("GET /v1/outputs", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, http.StatusOK, a.runtime.Outputs()) })
	a.mux.HandleFunc("GET /v1/rejections", a.rejections)
	a.mux.HandleFunc("GET /v1/late-rejections", a.rejections)
	a.mux.HandleFunc("GET /v1/rejects", a.rejections)
	a.mux.HandleFunc("GET /v1/evidence", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, a.runtime.Evidence(r.URL.Query().Get("node")))
	})
}

func (a *API) ingest(w http.ResponseWriter, r *http.Request) {
	var command domain.Command
	if !decode(w, r, &command) {
		return
	}
	batch, err := a.runtime.Ingest(command)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, batch)
}
func (a *API) applyFrontier(w http.ResponseWriter, r *http.Request) {
	var command runtime.FrontierCommand
	if !decode(w, r, &command) {
		return
	}
	batch, err := a.runtime.ApplyFrontier(command)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, batch)
}
func (a *API) openConsumer(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &body) {
		return
	}
	if strings.TrimSpace(body.Name) == "" {
		writeError(w, errors.New("consumer name is required"))
		return
	}
	writeJSON(w, http.StatusCreated, a.runtime.OpenConsumer(body.Name))
}
func (a *API) poll(w http.ResponseWriter, r *http.Request) {
	generation, err := strconv.ParseUint(r.URL.Query().Get("generation"), 10, 64)
	if err != nil {
		writeError(w, errors.New("valid generation is required"))
		return
	}
	after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	batches, err := a.runtime.Poll(r.PathValue("name"), generation, after, limit)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, batches)
}
func (a *API) ack(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Generation uint64 `json:"generation"`
		Batch      uint64 `json:"batch"`
	}
	if !decode(w, r, &body) {
		return
	}
	if err := a.runtime.Ack(r.PathValue("name"), body.Generation, body.Batch); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (a *API) checkpoint(w http.ResponseWriter, _ *http.Request) {
	path, err := a.runtime.Checkpoint()
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"path": path})
}

func (a *API) rejections(w http.ResponseWriter, r *http.Request) {
	items := a.runtime.Rejections()
	node := strings.TrimSpace(r.URL.Query().Get("node"))
	reason := strings.TrimSpace(r.URL.Query().Get("reason"))
	if node != "" || reason != "" {
		filtered := make([]domain.Rejection, 0, len(items))
		for _, item := range items {
			if reason != "" && item.Reason != reason {
				continue
			}
			if node != "" && item.ID != node && item.SealedOutput != node &&
				item.LateRef.String() != node && (item.SealedRef == nil || item.SealedRef.String() != node) {
				continue
			}
			filtered = append(filtered, item)
		}
		items = filtered
	}
	if items == nil {
		items = []domain.Rejection{}
	}
	writeJSON(w, http.StatusOK, items)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		writeError(w, err)
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, err error) {
	status := http.StatusBadRequest
	if errors.Is(err, publish.ErrConsumerFenced) {
		status = http.StatusConflict
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
func requestLimit(next http.Handler, max int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, max)
		next.ServeHTTP(w, r)
	})
}
