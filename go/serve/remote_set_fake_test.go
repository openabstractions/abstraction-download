package serve

import api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"

func (r *admissionRefusingRemote) SubmitSet(api.JobSet) (api.SetAcceptance, error) {
	return api.SetAcceptance{}, &api.ServiceError{Code: api.ServiceErrorCodeUnknownMethod}
}
