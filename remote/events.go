package remote

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/kinoforge/runnel"
)

func (c *Client) Events(ctx context.Context, after int64, limit int) ([]runnel.Event, error) {
	v := url.Values{"after": {strconv.FormatInt(after, 10)}}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	var out struct {
		Items []runnel.Event `json:"items"`
	}
	return out.Items, c.do(ctx, http.MethodGet, c.path("/events?"+v.Encode()), nil, &out)
}
