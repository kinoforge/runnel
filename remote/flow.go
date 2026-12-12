package remote

import (
	"context"
	"errors"
	"net/http"

	"github.com/kinoforge/runnel"
)

type flowStep struct {
	Name  string   `json:"name"`
	After []string `json:"after,omitempty"`
	jobRequest
}

type flowAnswer struct {
	Steps map[string]struct {
		ID        string `json:"id"`
		Duplicate bool   `json:"duplicate"`
		Error     string `json:"error"`
	} `json:"steps"`
}

func (c *Client) EnqueueFlow(ctx context.Context, f *runnel.Flow) (map[string]runnel.Inserted, error) {
	steps, err := f.Steps()
	if err != nil {
		return nil, err
	}
	body := struct {
		Steps []flowStep `json:"steps"`
	}{Steps: make([]flowStep, 0, len(steps))}
	for _, s := range steps {
		body.Steps = append(body.Steps, flowStep{Name: s.Name, After: s.After, jobRequest: request(s.Job)})
	}
	var out flowAnswer
	if err := c.do(ctx, http.MethodPost, c.path("/flows"), body, &out); err != nil {
		return nil, err
	}
	res := make(map[string]runnel.Inserted, len(out.Steps))
	for name, v := range out.Steps {
		in := runnel.Inserted{ID: v.ID, Duplicate: v.Duplicate}
		if v.Error != "" {
			in.Err = errors.New(v.Error)
		}
		res[name] = in
	}
	return res, nil
}
