package oms

const (
	DefaultSKU   = "white-corduroy-s"
	DefaultTitle = "White Corduroy Shirt (S)"
	DefaultStock = 5
)

// InternalStockRow mirrors internal_db.internal_stock.
type InternalStockRow struct {
	SKU       string `json:"sku"`
	Title     string `json:"title"`
	Stock     int    `json:"stock"`
	UpdatedAt int64  `json:"updated_at"`
}

// CurrentSnapshotRow mirrors internal_db.current_snapshots.
type CurrentSnapshotRow struct {
	SKU               string `json:"sku"`
	InternalSnapStock int    `json:"internal_snap_stock"`
	InternalSnapAt    int64  `json:"internal_snap_at"`
	MeeshoSnapStock   int    `json:"meesho_snap_stock"`
	MeeshoSnapAt      int64  `json:"meesho_snap_at"`
}

// SnapshotHistoryRow mirrors internal_db.snapshot_history.
type SnapshotHistoryRow struct {
	ID                int64  `json:"id"`
	SyncSeq           int    `json:"sync_seq"`
	TS                int64  `json:"ts"`
	SKU               string `json:"sku"`
	InternalSnapStock int    `json:"internal_snap_stock"`
	MeeshoSnapStock   int    `json:"meesho_snap_stock"`
	TriggerLabel      string `json:"trigger_label"`
}

// InternalTransactionRow mirrors internal_db.internal_transactions.
type InternalTransactionRow struct {
	ID          int64  `json:"id"`
	TS          int64  `json:"ts"`
	SKU         string `json:"sku"`
	Source      string `json:"source"`
	RefID       string `json:"ref_id"`
	Delta       int    `json:"delta"`
	BeforeStock int    `json:"before_stock"`
	AfterStock  int    `json:"after_stock"`
	Note        string `json:"note"`
}

// ProcessedEventRow mirrors internal_db.processed_events.
type ProcessedEventRow struct {
	EventKey    string `json:"event_key"`
	SKU         string `json:"sku"`
	EventType   string `json:"event_type"`
	Delta       int    `json:"delta"`
	EventTS     int64  `json:"event_ts"`
	ProcessedAt int64  `json:"processed_at"`
}

// SyncOutboxRow mirrors internal_db.sync_outbox.
type SyncOutboxRow struct {
	ID          int64  `json:"id"`
	SKU         string `json:"sku"`
	TargetStock int    `json:"target_stock"`
	Status      string `json:"status"`
	Attempts    int    `json:"attempts"`
	LastError   string `json:"last_error"`
	NextRetryAt int64  `json:"next_retry_at"`
	CreatedAt   int64  `json:"created_at"`
	SentAt      *int64 `json:"sent_at,omitempty"`
}

// EvaluatedEvent records the inclusion/exclusion decision for each Meesho order or return.
type EvaluatedEvent struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`       // ORDER or RETURN
	RawStatus string `json:"raw_status"` // PENDING, APPROVED, CANCELLED, CLAIM, IN_TRANSIT, PROCESSED
	Qty       int    `json:"qty"`
	Decision  string `json:"decision"` // INCLUDED or IGNORED
	Delta     int    `json:"delta"`
	Reason    string `json:"reason"`
}

// SyncProof is the structured dynamic mathematical proof persisted in sync_reports.proof_json.
type SyncProof struct {
	SyncSeq   int    `json:"sync_seq"`
	TS        int64  `json:"ts"`
	SKU       string `json:"sku"`
	StepLabel string `json:"step_label"`
	Status    string `json:"status"`

	// Check 1: Internal DB Integrity Check
	SnapIntT0            int                      `json:"snap_int_t0"`
	SnapIntAt0           int64                    `json:"snap_int_at0"`
	DeltaInt             int                      `json:"delta_int"`
	ExpectedInternal     int                      `json:"expected_internal"`
	LiveInternal         int                      `json:"live_internal"`
	InternalCheckStatus  string                   `json:"internal_check_status"`
	InternalEquation     string                   `json:"internal_equation"`
	InternalTransactions []InternalTransactionRow `json:"internal_transactions"`

	// Check 2: Meesho Inbound Event Filter & Verification
	SnapMshT0         int              `json:"snap_msh_t0"`
	SnapMshAt0        int64            `json:"snap_msh_at0"`
	DeltaMsh          int              `json:"delta_msh"`
	ExpectedMeesho    int              `json:"expected_meesho"`
	LiveMeesho        int              `json:"live_meesho"`
	MeeshoCheckStatus string           `json:"meesho_check_status"`
	MeeshoEquation    string           `json:"meesho_equation"`
	EvaluatedEvents   []EvaluatedEvent `json:"evaluated_events"`

	// Check 3: Net Authoritative Stock Resolution & Outbound Push
	FinalStock         int    `json:"final_stock"`
	ResolutionEquation string `json:"resolution_equation"`
	PushNeeded         bool   `json:"push_needed"`
	PushAction         string `json:"push_action"`
	PushHTTPStatus     int    `json:"push_http_status"`
	PushError          string `json:"push_error,omitempty"`
	NewSnapInt         int    `json:"new_snap_int"`
	NewSnapMsh         int    `json:"new_snap_msh"`
}

// SyncReportRow mirrors internal_db.sync_reports.
type SyncReportRow struct {
	ID        int64     `json:"id"`
	SyncSeq   int       `json:"sync_seq"`
	TS        int64     `json:"ts"`
	SKU       string    `json:"sku"`
	StepLabel string    `json:"step_label"`
	Status    string    `json:"status"`
	Proof     SyncProof `json:"proof"`
}

// InternalStateResponse is returned by GET /internal/state.
type InternalStateResponse struct {
	NowMs                int64                    `json:"now_ms"`
	Stock                InternalStockRow         `json:"stock"`
	CurrentSnapshot      CurrentSnapshotRow       `json:"current_snapshot"`
	SnapshotHistory      []SnapshotHistoryRow     `json:"snapshot_history"`
	InternalTransactions []InternalTransactionRow `json:"internal_transactions"`
	ProcessedEvents      []ProcessedEventRow      `json:"processed_events"`
	SyncOutbox           []SyncOutboxRow          `json:"sync_outbox"`
	SyncReports          []SyncReportRow          `json:"sync_reports"`
}
