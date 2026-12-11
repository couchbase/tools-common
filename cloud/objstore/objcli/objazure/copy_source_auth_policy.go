package objazure

import (
	"net/http"
	"slices"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
)

// copySourceAuthPolicy authorizes the source of "copy from URL" requests (e.g. 'StageBlockFromURL') using the request's
// own token, since token credentials can't sign a SAS for the source URL.
//
// NOTE: Must run after the SDK's authentication policy, see 'withCopySourceAuthPolicy'.
type copySourceAuthPolicy struct{}

// Do implements the 'policy.Policy' interface.
func (copySourceAuthPolicy) Do(req *policy.Request) (*http.Response, error) {
	header := req.Raw().Header

	// The SDK uses lower-case keys for these headers, so we do the same.
	//
	//nolint:staticcheck
	if auth := header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") && len(header["x-ms-copy-source"]) != 0 {
		header["x-ms-copy-source-authorization"] = []string{auth}
	}

	return req.Next()
}

// withCopySourceAuthPolicy returns a copy of the given options with the 'copySourceAuthPolicy' added. The given options
// aren't modified, as they belong to the caller.
//
// The policy is added as a per-retry policy, as these run after the SDK's own per-retry policies, which include the
// authentication policy that sets the 'Authorization' header. Per-call policies run before it, so would see no token.
func withCopySourceAuthPolicy(options *service.ClientOptions) *service.ClientOptions {
	var cloned service.ClientOptions

	if options != nil {
		cloned = *options
	}

	cloned.PerRetryPolicies = append(slices.Clone(cloned.PerRetryPolicies), copySourceAuthPolicy{})

	return &cloned
}
