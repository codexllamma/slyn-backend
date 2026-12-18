package oms

import (
	"context"
	"fmt"
)

// ScenarioStep describes one clickable timeline step in a test case.
type ScenarioStep struct {
	Index int    `json:"index"`
	Label string `json:"label"`
	Kind  string `json:"kind"` // MUTATION or SYNC
}

// ScenarioDef describes one of the 8 pre-built edge-case test scenarios.
type ScenarioDef struct {
	ID              string         `json:"id"`
	Title           string         `json:"title"`
	Hypothesis      string         `json:"hypothesis"`
	ExpectedOutcome string         `json:"expected_outcome"`
	InitialStock    int            `json:"initial_stock"`
	Steps           []ScenarioStep `json:"steps"`
}

// StepResult is returned by POST /api/scenarios/{id}/step/{step_index}.
type StepResult struct {
	ScenarioID string     `json:"scenario_id"`
	StepIndex  int        `json:"step_index"`
	StepLabel  string     `json:"step_label"`
	Kind       string     `json:"kind"`
	Message    string     `json:"message"`
	Proof      *SyncProof `json:"proof,omitempty"`
}

// Scenarios returns all 8 built-in test scenarios.
func Scenarios() []ScenarioDef {
	return []ScenarioDef{
		{
			ID:              "TC-1",
			Title:           "TC-1: Basic Inbound Order",
			Hypothesis:      "Both DBs start at 5 (5:00 PM). Meesho order placed & approved at 5:30 PM (meesho_stock -> 4).",
			ExpectedOutcome: "Sync 1 (6:00 PM): 5 + 0 + (-1) = 4. Internal DB updates 5 -> 4, both snapshots advance to 4.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Apply 5:30 PM Meesho Order (-1)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (6:00 PM)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-2",
			Title:           "TC-2: Dual Conflict (Meesho Order + Offline Sale)",
			Hypothesis:      "Both start at 5 (5:00 PM). Meesho approved order at 5:30 PM (meesho=4), offline admin sale at 5:45 PM (internal=4).",
			ExpectedOutcome: "Sync 1 (6:00 PM): SnapInt(5) + DeltaInt(-1) + DeltaMsh(-1) = 3. Both DBs & snapshots converge to 3 (never 4).",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Apply 5:30 PM Meesho Order (-1)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Apply 5:45 PM Offline Sale (-1)", Kind: "MUTATION"},
				{Index: 2, Label: "3. Run Sync 1 (6:00 PM)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-3",
			Title:           "TC-3: Unapproved Order & Return Claim Gate",
			Hypothesis:      "Both start at 5. Order #1 is PENDING (unapproved); Return #1 is CLAIM and Return #2 is IN_TRANSIT.",
			ExpectedOutcome: "Sync 1: All 3 events explicitly logged as IGNORED; stock stays 5. Approve Order #1 -> Sync 2: Stock drops 5 -> 4.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Create PENDING Order + CLAIM & IN_TRANSIT Returns", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Gate Check)", Kind: "SYNC"},
				{Index: 2, Label: "3. Approve Order #1", Kind: "MUTATION"},
				{Index: 3, Label: "4. Run Sync 2 (Post-Approval)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-4",
			Title:           "TC-4: Full Order -> Return In-Transit -> Processed",
			Hypothesis:      "Starts at 5. Order #1 approved (5 -> 4). Later customer returns item (IN_TRANSIT), then warehouse marks return PROCESSED.",
			ExpectedOutcome: "Sync 1 (Approved): 5 -> 4. Sync 2 (In-Transit): Held at 4. Sync 3 (Processed): Restocked 4 -> 5.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Place & Approve Order #1 (-1)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Approved)", Kind: "SYNC"},
				{Index: 2, Label: "3. Customer Return IN_TRANSIT", Kind: "MUTATION"},
				{Index: 3, Label: "4. Run Sync 2 (In-Transit)", Kind: "SYNC"},
				{Index: 4, Label: "5. Warehouse Marks Return PROCESSED", Kind: "MUTATION"},
				{Index: 5, Label: "6. Run Sync 3 (Processed)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-5",
			Title:           "TC-5: Order Approved Then Cancelled",
			Hypothesis:      "Starts at 5. Order #1 (qty: 2) approved (5 -> 3), then cancelled before dispatch.",
			ExpectedOutcome: "Sync 1 (Approved): 5 -> 3. Sync 2 (Cancelled): Restocked 3 -> 5. Re-running Sync 3 is a strict no-op (5).",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Place & Approve Order #1 (qty: 2)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Approved)", Kind: "SYNC"},
				{Index: 2, Label: "3. Cancel Order #1 Before Dispatch", Kind: "MUTATION"},
				{Index: 3, Label: "4. Run Sync 2 (Cancelled)", Kind: "SYNC"},
				{Index: 4, Label: "5. Run Sync 3 (Duplicate Replay)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-6",
			Title:           "TC-6: Manual Seller Panel Drift Self-Healing",
			Hypothesis:      "Both start at 5. Someone manually edits Meesho Seller Panel stock to 99 with no order.",
			ExpectedOutcome: "Sync 1: Expected Meesho(5) != Live(99) -> flags DRIFT_DETECTED, overwrites Meesho 99 -> 5.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Edit Meesho Panel Stock (5 -> 99)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Drift Check)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-7",
			Title:           "TC-7: Drift + Concurrent Approved Order",
			Hypothesis:      "Both start at 5. Approved order (-1) lands AND Seller Panel stock is manually edited to 20.",
			ExpectedOutcome: "Sync 1: Flags DRIFT_DETECTED, still applies verified -1 order (5 -> 4), overwrites Meesho 20 -> 4.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Approved Order (-1) + Panel Edit (-> 20)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Drift + Order)", Kind: "SYNC"},
			},
		},
		{
			ID:              "TC-8",
			Title:           "TC-8: Meesho Outage (500) & Outbox Recovery",
			Hypothesis:      "Both start at 5. Offline sale (-2 -> 3) happens while Meesho returns HTTP 500.",
			ExpectedOutcome: "Sync 1 (Outage): Push fails, outbox queues target=3 (FAILED), snapshots stay at 5. Restore Meesho -> Sync 2: Outbox retries, pushes 3, snapshots advance to 3.",
			InitialStock:    5,
			Steps: []ScenarioStep{
				{Index: 0, Label: "1. Enable Meesho 500 Outage + Offline Sale (-2)", Kind: "MUTATION"},
				{Index: 1, Label: "2. Run Sync 1 (Outage)", Kind: "SYNC"},
				{Index: 2, Label: "3. Restore Meesho (HTTP 200)", Kind: "MUTATION"},
				{Index: 3, Label: "4. Run Sync 2 (Recovery)", Kind: "SYNC"},
			},
		},
	}
}

func findScenario(id string) (ScenarioDef, bool) {
	for _, s := range Scenarios() {
		if s.ID == id {
			return s, true
		}
	}
	return ScenarioDef{}, false
}

// LoadScenario resets both meesho_db and internal_db to the scenario's T0 state.
func (e *Engine) LoadScenario(ctx context.Context, id string) (ScenarioDef, error) {
	sc, ok := findScenario(id)
	if !ok {
		return ScenarioDef{}, fmt.Errorf("unknown scenario %q", id)
	}
	if err := e.Reset(ctx, sc.InitialStock); err != nil {
		return ScenarioDef{}, err
	}
	return sc, nil
}

// RunScenarioStep executes a single real API mutation or sync step for the given scenario.
func (e *Engine) RunScenarioStep(ctx context.Context, id string, stepIndex int) (StepResult, error) {
	sc, ok := findScenario(id)
	if !ok {
		return StepResult{}, fmt.Errorf("unknown scenario %q", id)
	}
	if stepIndex < 0 || stepIndex >= len(sc.Steps) {
		return StepResult{}, fmt.Errorf("invalid step index %d for %s", stepIndex, id)
	}
	step := sc.Steps[stepIndex]
	res := StepResult{
		ScenarioID: id,
		StepIndex:  stepIndex,
		StepLabel:  step.Label,
		Kind:       step.Kind,
	}

	switch id {
	case "TC-1":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 1, "APPROVED")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created & approved %s (qty: 1); meesho_stock -> 4", ord.OrderID)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (6:00 PM)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 complete: final_stock=%d", p.FinalStock)
		}

	case "TC-2":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 1, "APPROVED")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created & approved %s (qty: 1); meesho_stock -> 4", ord.OrderID)
		case 1:
			st, err := e.AdjustInternalStock(ctx, DefaultSKU, -1, "OFFLINE_SALE", "POS-545PM", "Offline admin sale at 5:45 PM")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Recorded offline sale (-1); internal_stock -> %d", st.Stock)
		case 2:
			p, err := e.Sync(ctx, "Sync 1 (6:00 PM)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 converged: final_stock=%d", p.FinalStock)
		}

	case "TC-3":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 1, "PENDING")
			if err != nil {
				return res, err
			}
			r1, err := e.meesho.CreateReturn(ctx, "MSH-ORD-PRIOR-1", 1, "CLAIM")
			if err != nil {
				return res, err
			}
			r2, err := e.meesho.CreateReturn(ctx, "MSH-ORD-PRIOR-2", 1, "IN_TRANSIT")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created %s (PENDING), %s (CLAIM), %s (IN_TRANSIT)", ord.OrderID, r1.ReturnID, r2.ReturnID)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Gate Check)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 complete: all 3 events ignored, final_stock=%d", p.FinalStock)
		case 2:
			ord, err := e.meesho.ApproveOrder(ctx, "MSH-ORD-1")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Approved %s; meesho_stock -> 4", ord.OrderID)
		case 3:
			p, err := e.Sync(ctx, "Sync 2 (Post-Approval)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 2 complete: final_stock=%d", p.FinalStock)
		}

	case "TC-4":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 1, "APPROVED")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created & approved %s; meesho_stock -> 4", ord.OrderID)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Approved)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 complete: final_stock=%d", p.FinalStock)
		case 2:
			ret, err := e.meesho.CreateReturn(ctx, "MSH-ORD-1", 1, "IN_TRANSIT")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created %s (IN_TRANSIT) for MSH-ORD-1", ret.ReturnID)
		case 3:
			p, err := e.Sync(ctx, "Sync 2 (In-Transit)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 2 held at final_stock=%d", p.FinalStock)
		case 4:
			ret, err := e.meesho.UpdateReturnStatus(ctx, "MSH-RET-1", "PROCESSED")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Marked %s PROCESSED; meesho_stock -> 5", ret.ReturnID)
		case 5:
			p, err := e.Sync(ctx, "Sync 3 (Processed)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 3 restocked: final_stock=%d", p.FinalStock)
		}

	case "TC-5":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 2, "APPROVED")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Created & approved %s (qty: 2); meesho_stock -> 3", ord.OrderID)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Approved)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 complete: final_stock=%d", p.FinalStock)
		case 2:
			ord, err := e.meesho.CancelOrder(ctx, "MSH-ORD-1")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Cancelled %s; meesho_stock -> 5", ord.OrderID)
		case 3:
			p, err := e.Sync(ctx, "Sync 2 (Cancelled)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 2 restocked: final_stock=%d", p.FinalStock)
		case 4:
			p, err := e.Sync(ctx, "Sync 3 (Duplicate Replay)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 3 strict no-op: final_stock=%d", p.FinalStock)
		}

	case "TC-6":
		switch stepIndex {
		case 0:
			if _, err := e.meesho.PushStock(ctx, DefaultSKU, 99); err != nil {
				return res, err
			}
			res.Message = "Manually edited meesho_stock to 99 (no order)"
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Drift Check)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 %s: overwrote Meesho 99 -> %d", p.MeeshoCheckStatus, p.FinalStock)
		}

	case "TC-7":
		switch stepIndex {
		case 0:
			ord, err := e.meesho.CreateOrder(ctx, DefaultSKU, 1, "APPROVED")
			if err != nil {
				return res, err
			}
			if _, err := e.meesho.PushStock(ctx, DefaultSKU, 20); err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Approved %s (-1) AND manually edited meesho_stock to 20", ord.OrderID)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Drift + Order)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 %s: applied -1, overwrote Meesho 20 -> %d", p.MeeshoCheckStatus, p.FinalStock)
		}

	case "TC-8":
		switch stepIndex {
		case 0:
			if err := e.meesho.SetOutage(ctx, true); err != nil {
				return res, err
			}
			st, err := e.AdjustInternalStock(ctx, DefaultSKU, -2, "OFFLINE_SALE", "POS-OUTAGE", "Offline sale (-2) during Meesho 500 outage")
			if err != nil {
				return res, err
			}
			res.Message = fmt.Sprintf("Enabled Meesho 500 outage + offline sale (-2 -> %d)", st.Stock)
		case 1:
			p, err := e.Sync(ctx, "Sync 1 (Outage)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 1 status=%s (snapshots held at %d)", p.Status, p.NewSnapInt)
		case 2:
			if err := e.meesho.SetOutage(ctx, false); err != nil {
				return res, err
			}
			res.Message = "Restored Meesho (HTTP 200)"
		case 3:
			p, err := e.Sync(ctx, "Sync 2 (Recovery)")
			if err != nil {
				return res, err
			}
			res.Proof = &p
			res.Message = fmt.Sprintf("Sync 2 recovered: status=%s, final_stock=%d", p.Status, p.FinalStock)
		}
	}

	return res, nil
}
