package observability

import (
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
)

type Metrics struct {
	HTTPRequests  atomic.Uint64
	JobsCreated   atomic.Uint64
	JobsSucceeded atomic.Uint64
	JobsRetried   atomic.Uint64
	JobsDead      atomic.Uint64
}

func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintf(w, `# HELP jobplatform_http_requests_total Total HTTP requests.
# TYPE jobplatform_http_requests_total counter
jobplatform_http_requests_total %s
# HELP jobplatform_jobs_created_total Jobs accepted by the API.
# TYPE jobplatform_jobs_created_total counter
jobplatform_jobs_created_total %s
# HELP jobplatform_jobs_processed_total Jobs successfully processed by workers.
# TYPE jobplatform_jobs_processed_total counter
jobplatform_jobs_processed_total{result="success"} %s
jobplatform_jobs_processed_total{result="retry"} %s
jobplatform_jobs_processed_total{result="dead"} %s
`,
			strconv.FormatUint(m.HTTPRequests.Load(), 10),
			strconv.FormatUint(m.JobsCreated.Load(), 10),
			strconv.FormatUint(m.JobsSucceeded.Load(), 10),
			strconv.FormatUint(m.JobsRetried.Load(), 10),
			strconv.FormatUint(m.JobsDead.Load(), 10))
	})
}

func (m *Metrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.HTTPRequests.Add(1)
		next.ServeHTTP(w, r)
	})
}
