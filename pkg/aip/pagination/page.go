// Package pagination parses query-bound keyset pagination independently of transport.
package pagination

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"

	"github.com/go-kratos/kratos/v3/errors"
	aip "go.einride.tech/aip/pagination"
	"google.golang.org/protobuf/proto"
)

const DefaultPageSize = 20
const MaxPageSize = 100

type Request = aip.Request

// Cursor is an immutable boundary. Storage adapters use Values to decode it;
// services and domain code only pass it through.
type Cursor struct{ encoded string }

// NewCursor copies storage sort values into an immutable boundary.
func NewCursor(values ...string) *Cursor {
	if len(values) == 0 {
		return nil
	}
	data, _ := json.Marshal(values)
	return &Cursor{encoded: string(data)}
}

func (c *Cursor) IsZero() bool { return c == nil || c.encoded == "" }

// Values returns an independent copy for storage adapters.
func (c *Cursor) Values() []string {
	if c == nil {
		return nil
	}
	var values []string
	_ = json.Unmarshal([]byte(c.encoded), &values)
	return values
}

// Page contains only storage-facing pagination inputs.
type Page struct {
	Size   int
	Cursor *Cursor
}

// Parsed retains token protocol state at the transport boundary.
type Parsed struct {
	Page  Page
	query string
}

// Parse applies page-size defaults and validates the query-bound cursor.
func Parse(req Request) (Parsed, error) {
	if req == nil || !req.ProtoReflect().IsValid() {
		return Parsed{}, invalid("request", "must be a non-nil protobuf message")
	}
	size := req.GetPageSize()
	if size < 0 {
		return Parsed{}, invalid("page_size", "must be nonnegative")
	}
	if size == 0 {
		size = DefaultPageSize
	}
	if size > MaxPageSize {
		size = MaxPageSize
	}
	cursor, query, err := parseCursor(req)
	if err != nil {
		return Parsed{}, err
	}
	return Parsed{Page: Page{Size: int(size), Cursor: NewCursor(cursor...)}, query: query}, nil
}
func invalid(field, message string) error {
	return errors.BadRequest("INVALID_LIST_ARGUMENT", field+": "+message)
}

// cursorToken carries the last returned row's sort values, not a row offset.
// The digest binds the query; it is not an authentication signature.
type cursorToken struct {
	Version int      `json:"v"`
	Query   string   `json:"q"`
	Values  []string `json:"k"`
}

// NextPageToken serializes the last returned row's sort values. Call only when
// a look-ahead row proves another page exists. An empty cursor ends pagination.
func (p Parsed) NextPageToken(cursor *Cursor) string {
	if cursor.IsZero() {
		return ""
	}
	encoded, _ := json.Marshal(cursorToken{Version: 2, Query: p.query, Values: cursor.Values()})
	return base64.RawURLEncoding.EncodeToString(encoded)
}

func parseCursor(req Request) ([]string, string, error) {
	cloned := proto.Clone(req)
	message := cloned.ProtoReflect()
	message.Clear(message.Descriptor().Fields().ByName("page_size"))
	message.Clear(message.Descriptor().Fields().ByName("page_token"))
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cloned)
	if err != nil {
		return nil, "", invalid("page_token", "cannot fingerprint request")
	}
	hash := sha256.New()
	hash.Write(wire)
	query := hex.EncodeToString(hash.Sum(nil))
	if req.GetPageToken() == "" {
		return nil, query, nil
	}
	if len(req.GetPageToken()) > 16384 {
		return nil, "", invalid("page_token", "token is too large")
	}
	raw, err := base64.RawURLEncoding.DecodeString(req.GetPageToken())
	if err != nil {
		return nil, "", invalid("page_token", "invalid cursor encoding")
	}
	var token cursorToken
	if err := json.Unmarshal(raw, &token); err != nil || token.Version != 2 || token.Query != query || len(token.Values) == 0 || len(token.Values) > 64 {
		return nil, "", invalid("page_token", "invalid cursor or changed query")
	}
	return token.Values, query, nil
}
