package writer

// Names of the metrics, from docs/design/ledger.md §13.
const (
	metricBatchCommit = "batch_commit_seconds"    // From the start of a batch, a new connection included, to its confirmed commit
	metricPosting     = "posting_seconds"         // From the arrival of a request to the commit that posted it
	metricUnknown     = "commit_unknown_total"    // Commits that returned an error
	metricRefused     = "batch_refused_total"     // Batches that ended the writer with ErrRefused, or with ErrHistory after their commit
	metricReplay      = "idempotent_replay_total" // Requests that got an answer from before
)
