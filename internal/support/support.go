package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/tracking"
)

var (
	errOrderGone = httpx.NewError(http.StatusNotFound, "ORDER_NOT_FOUND", "order not found")
	errNoOrders  = httpx.NewError(http.StatusNotFound, "NO_ORDERS", "you have no orders yet")
)

type Service struct {
	db     *pgxpool.Pool
	riders *riders.Store
	claude *anthropic.Client // nil: answer from templates
	model  string
	now    func() time.Time
}

// New returns the support service. With an empty apiKey it never calls Claude.
func New(db *pgxpool.Pool, rs *riders.Store, apiKey, model string) *Service {
	s := &Service{db: db, riders: rs, model: model, now: time.Now}
	if apiKey != "" {
		c := anthropic.NewClient(option.WithAPIKey(apiKey))
		s.claude = &c
	}
	return s
}

// Facts is everything support may say about one order: get_order's tool result, and the
// authoritative block returned next to every answer.
type Facts struct {
	OrderID            string   `json:"order_id"`
	Status             string   `json:"status"`
	StatusMeaning      string   `json:"status_meaning"`
	PaymentStatus      string   `json:"payment_status"`
	PlacedMinutesAgo   int      `json:"placed_minutes_ago"`
	RiderAssigned      bool     `json:"rider_assigned"`
	RiderLocationKnown bool     `json:"rider_location_known"`
	ETAMinutes         *int     `json:"eta_minutes"`
	ETAAt              *string  `json:"eta_at"`
	Delayed            bool     `json:"delayed"`
	DelayReasons       []Reason `json:"delay_reasons"`
	CancelReason       *string  `json:"cancel_reason,omitempty"`
}

var meaning = map[string]string{
	orders.Placed:    "order placed, waiting for the restaurant to accept",
	orders.Accepted:  "the restaurant accepted and is preparing the food",
	orders.Ready:     "the food is ready; a rider is being assigned or is on the way to the restaurant",
	orders.PickedUp:  "the rider has the food and is on the way to the customer",
	orders.Delivered: "delivered",
	orders.Cancelled: "cancelled",
}

// facts loads an order the caller may see (their own, or any for admins) and derives ETA and delay.
func (s *Service) facts(ctx context.Context, me auth.Principal, orderID string) (*Facts, error) {
	var u pgtype.UUID
	if u.Scan(orderID) != nil {
		return nil, errOrderGone
	}
	o, err := orders.Load(ctx, s.db, orderID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && me.Role != auth.Admin && o.CustomerID != me.ID) {
		return nil, errOrderGone
	} else if err != nil {
		return nil, err
	}
	now := s.now()
	var pos *orders.Point
	if o.RiderID != nil {
		if lat, lng, ok, err := s.riders.Position(ctx, *o.RiderID); err == nil && ok {
			pos = &orders.Point{Lat: lat, Lng: lng}
		}
	}
	var expired int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM dispatch_offers WHERE order_id = $1 AND status = 'EXPIRED'`, orderID).Scan(&expired); err != nil {
		return nil, err
	}
	reasons := Classify(o, expired, now)
	f := &Facts{
		OrderID: o.ID, Status: o.Status, StatusMeaning: meaning[o.Status], PaymentStatus: o.PaymentStatus,
		PlacedMinutesAgo: int(now.Sub(o.CreatedAt).Minutes()), RiderAssigned: o.RiderID != nil, RiderLocationKnown: pos != nil,
		Delayed: len(reasons) > 0, DelayReasons: reasons, CancelReason: o.CancelReason,
	}
	if f.DelayReasons == nil {
		f.DelayReasons = []Reason{}
	}
	if eta := tracking.ETA(o, pos, now); eta != nil {
		// UTC with zone, so neither the model nor a client mistakes the server's clock for the customer's.
		m, at := int(eta.Round(time.Minute).Minutes()), now.Add(*eta).UTC().Format(time.RFC3339)
		f.ETAMinutes, f.ETAAt = &m, &at
	}
	return f, nil
}

type recent struct {
	OrderID          string `json:"order_id"`
	Status           string `json:"status"`
	PlacedMinutesAgo int    `json:"placed_minutes_ago"`
}

func (s *Service) recentOrders(ctx context.Context, me auth.Principal) ([]recent, error) {
	rows, err := s.db.Query(ctx, `SELECT id::text, status, (extract(epoch FROM now() - created_at) / 60)::int
		FROM orders WHERE customer_id = $1 ORDER BY created_at DESC LIMIT 5`, me.ID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[recent])
}

type event struct {
	At         time.Time       `json:"at"`
	Type       string          `json:"type"`
	FromStatus *string         `json:"from_status"`
	ToStatus   *string         `json:"to_status"`
	By         *string         `json:"by"`
	Data       json.RawMessage `json:"data"`
}

func (s *Service) timeline(ctx context.Context, me auth.Principal, orderID string) ([]event, error) {
	if _, err := s.facts(ctx, me, orderID); err != nil { // ownership check
		return nil, err
	}
	rows, err := s.db.Query(ctx, `SELECT created_at, type, from_status, to_status, actor_role, data
		FROM order_events WHERE order_id = $1 ORDER BY id`, orderID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[event])
}

// runTool executes one tool call for the caller. Ownership is enforced here, not by the prompt.
func (s *Service) runTool(ctx context.Context, me auth.Principal, name string, input []byte) (any, error) {
	var in struct {
		OrderID string `json:"order_id"`
	}
	_ = json.Unmarshal(input, &in)
	switch name {
	case "list_recent_orders":
		return s.recentOrders(ctx, me)
	case "get_order":
		return s.facts(ctx, me, in.OrderID)
	case "get_order_timeline":
		return s.timeline(ctx, me, in.OrderID)
	}
	return nil, fmt.Errorf("unknown tool %q", name)
}

const systemPrompt = `You are the customer support assistant for Tomato, a food delivery service.
You answer questions like "where is my order?" and "why is it late?".

Rules:
- Every fact you state (status, rider, timing, delay cause) must come from a tool result in this conversation. Call get_order before answering about an order.
- Never guess or infer a status, rider position, time or delay cause that the tools did not return. If the data doesn't say, say you don't have that information.
- If no order id is given, call list_recent_orders and use the most recent active order (or the most recent order if none is active).
- To explain lateness, use delay_reasons from get_order. If delayed is false, say the order is on track.
- If a tool returns an error, say you couldn't find that order.
- Answer in one to three short, friendly sentences. Use the ETA in minutes when there is one. Don't show internal ids or status codes unless asked.`

var tools = []anthropic.BetaToolUnionParam{
	{OfTool: &anthropic.BetaToolParam{
		Name:        "list_recent_orders",
		Description: anthropic.String("The customer's 5 most recent orders, newest first, with status and how long ago each was placed."),
		InputSchema: anthropic.BetaToolInputSchemaParam{Properties: map[string]any{}},
	}},
	{OfTool: &anthropic.BetaToolParam{
		Name:        "get_order",
		Description: anthropic.String("Current facts for one order: status and its meaning, payment, whether a rider is assigned, ETA, and computed delay reasons."),
		InputSchema: anthropic.BetaToolInputSchemaParam{
			Properties: map[string]any{"order_id": map[string]any{"type": "string", "description": "The order id"}},
			Required:   []string{"order_id"},
		},
	}},
	{OfTool: &anthropic.BetaToolParam{
		Name:        "get_order_timeline",
		Description: anthropic.String("Everything that happened to an order, oldest first: payment, status changes, rider offers made, expired and accepted."),
		InputSchema: anthropic.BetaToolInputSchemaParam{
			Properties: map[string]any{"order_id": map[string]any{"type": "string", "description": "The order id"}},
			Required:   []string{"order_id"},
		},
	}},
}

const maxTurns = 6

// askClaude runs the tool loop and returns the answer text and the tools it called.
func (s *Service) askClaude(ctx context.Context, me auth.Principal, question, orderID string) (string, []string, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	prompt := question
	if orderID != "" {
		prompt += "\n\n(The customer is asking about order " + orderID + ".)"
	}
	messages := []anthropic.BetaMessageParam{anthropic.NewBetaUserMessage(anthropic.NewBetaTextBlock(prompt))}
	var used []string
	for range maxTurns {
		resp, err := s.claude.Beta.Messages.New(ctx, anthropic.BetaMessageNewParams{
			Model:        s.model,
			MaxTokens:    4096,
			System:       []anthropic.BetaTextBlockParam{{Text: systemPrompt}},
			Tools:        tools,
			Messages:     messages,
			OutputConfig: anthropic.BetaOutputConfigParam{Effort: anthropic.BetaOutputConfigEffortLow}, // short lookups: low effort is plenty
			// If a safety classifier declines, the API re-serves the request on a fallback model in the same call.
			Fallbacks: anthropic.BetaFallbacksParamOfDefault(),
			Betas:     []anthropic.AnthropicBeta{anthropic.AnthropicBetaServerSideFallback2026_07_01},
		})
		if err != nil {
			return "", used, err
		}
		if resp.StopReason == anthropic.BetaStopReasonRefusal {
			return "", used, errors.New("model declined")
		}
		messages = append(messages, resp.ToParam())
		var text strings.Builder
		var results []anthropic.BetaContentBlockParamUnion
		for _, block := range resp.Content {
			switch b := block.AsAny().(type) {
			case anthropic.BetaTextBlock:
				text.WriteString(b.Text)
			case anthropic.BetaToolUseBlock:
				used = append(used, b.Name)
				out, err := s.runTool(ctx, me, b.Name, []byte(b.JSON.Input.Raw()))
				if err != nil {
					var apiErr *httpx.Error
					if !errors.As(err, &apiErr) {
						return "", used, err // a database failure, not something to tell the model
					}
					results = append(results, anthropic.NewBetaToolResultBlock(b.ID, apiErr.Message, true))
					continue
				}
				data, _ := json.Marshal(out)
				results = append(results, anthropic.NewBetaToolResultBlock(b.ID, string(data), false))
			}
		}
		if resp.StopReason != anthropic.BetaStopReasonToolUse {
			if strings.TrimSpace(text.String()) == "" {
				return "", used, fmt.Errorf("no answer (stop reason %s)", resp.StopReason)
			}
			return strings.TrimSpace(text.String()), used, nil
		}
		messages = append(messages, anthropic.NewBetaUserMessage(results...))
	}
	return "", used, errors.New("too many tool rounds")
}

// sentence describes an active order to the customer.
func sentence(f *Facts) string {
	switch f.Status {
	case orders.Placed:
		if f.PaymentStatus != "PAID" {
			return "Your order is placed and we're waiting for the payment to be confirmed."
		}
		return "Your order is placed and waiting for the restaurant to accept it."
	case orders.Accepted:
		return "The restaurant has accepted your order and is preparing it."
	case orders.Ready:
		if f.RiderAssigned {
			return "Your food is ready and a rider is on the way to pick it up."
		}
		return "Your food is ready and we're assigning a rider."
	case orders.PickedUp:
		return "Your rider has picked up your order and is on the way to you."
	}
	return "Your order is " + f.StatusMeaning + "."
}

// template answers from the same facts without a model.
func template(question string, f *Facts) string {
	var b strings.Builder
	switch f.Status {
	case orders.Delivered:
		b.WriteString("Your order has been delivered.")
	case orders.Cancelled:
		b.WriteString("Your order was cancelled")
		if f.CancelReason != nil {
			b.WriteString(" (" + *f.CancelReason + ")")
		}
		b.WriteString(".")
	default:
		b.WriteString(sentence(f))
		if f.ETAMinutes != nil {
			// Minutes only: the server doesn't know the customer's time zone.
			fmt.Fprintf(&b, " Estimated arrival in about %d min.", *f.ETAMinutes)
		}
	}
	q := strings.ToLower(question)
	asksWhy := strings.Contains(q, "late") || strings.Contains(q, "why") || strings.Contains(q, "delay") || strings.Contains(q, "long")
	switch {
	case f.Delayed:
		details := make([]string, len(f.DelayReasons))
		for i, r := range f.DelayReasons {
			details[i] = r.Detail
		}
		b.WriteString(" It's running late: " + strings.Join(details, "; ") + ".")
	case asksWhy && f.Status != orders.Delivered && f.Status != orders.Cancelled:
		b.WriteString(" It isn't delayed: every step so far is within its usual time.")
	}
	return b.String()
}

type askRequest struct {
	Question string `json:"question"`
	OrderID  string `json:"order_id"`
}

type askResponse struct {
	Answer    string   `json:"answer"`
	Source    string   `json:"source"` // "claude" or "template"
	Order     *Facts   `json:"order"`  // the authoritative data the answer is based on
	ToolsUsed []string `json:"tools_used"`
}

// Ask serves POST /api/support/ask for customers (their own orders) and admins (any order, order_id required).
func (s *Service) Ask() http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		ctx, me := r.Context(), auth.FromContext(r.Context())
		var req askRequest
		if err := httpx.DecodeLoose(w, r, &req); err != nil {
			return err
		}
		req.Question = strings.TrimSpace(req.Question)
		if req.Question == "" || len(req.Question) > 1000 {
			return httpx.ValidationError{"question": "required, at most 1000 characters"}.Err()
		}
		if me.Role == auth.Admin && req.OrderID == "" {
			return httpx.ValidationError{"order_id": "required for admins"}.Err()
		}

		// Resolve the order the answer is about, so the response always carries its real facts.
		orderID := req.OrderID
		if orderID == "" {
			list, err := s.recentOrders(ctx, me)
			if err != nil {
				return err
			}
			if len(list) == 0 {
				return errNoOrders
			}
			orderID = list[0].OrderID
			for _, o := range list {
				if o.Status != orders.Delivered && o.Status != orders.Cancelled {
					orderID = o.OrderID
					break
				}
			}
		}
		f, err := s.facts(ctx, me, orderID)
		if err != nil {
			return err
		}

		res := askResponse{Order: f, ToolsUsed: []string{}, Source: "template"}
		if s.claude != nil {
			answer, used, err := s.askClaude(ctx, me, req.Question, req.OrderID)
			if err == nil {
				res.Answer, res.Source, res.ToolsUsed = answer, "claude", used
			} else {
				slog.WarnContext(ctx, "support: Claude failed, answering from template", "err", err)
			}
		}
		if res.Source == "template" {
			res.Answer = template(req.Question, f)
		}
		httpx.JSON(w, http.StatusOK, res)
		return nil
	})
}

// Delays serves GET /api/admin/delays: active orders running late, and why, computed from timestamps.
func (s *Service) Delays() http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		ctx, me := r.Context(), auth.FromContext(r.Context())
		rows, err := s.db.Query(ctx, `SELECT id::text FROM orders
			WHERE status NOT IN ('DELIVERED', 'CANCELLED') AND created_at > now() - interval '24 hours'
			ORDER BY created_at LIMIT 2000`)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		type delayed struct {
			OrderID string   `json:"order_id"`
			Status  string   `json:"status"`
			Reasons []Reason `json:"reasons"`
		}
		out := []delayed{}
		counts := map[string]int{}
		// shortcut: one facts() per active order; fine for a 24 h window at this scale, a single SQL pass beyond it.
		for _, id := range ids {
			f, err := s.facts(ctx, me, id)
			if errors.Is(err, errOrderGone) {
				continue
			} else if err != nil {
				return err
			}
			if f.Delayed {
				out = append(out, delayed{f.OrderID, f.Status, f.DelayReasons})
				for _, r := range f.DelayReasons {
					counts[r.Code]++
				}
			}
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"active": len(ids), "delayed": out, "counts": counts})
		return nil
	})
}
