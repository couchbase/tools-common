package objazure

import (
	"context"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/require"

	"github.com/couchbase/tools-common/cloud/v9/objstore/objcli"
	"github.com/couchbase/tools-common/types/v2/ptr"
)

const (
	testServiceURL = "https://account.blob.core.windows.net/"
	testSourceURL  = "https://account.blob.core.windows.net/container/src"
)

// staticTokenCredential is a token credential which always returns the same token.
type staticTokenCredential struct{}

func (staticTokenCredential) GetToken(_ context.Context, _ policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// recordingTransport records the last request it was given, and responds with '201 Created'.
type recordingTransport struct {
	req *http.Request
}

func (r *recordingTransport) Do(req *http.Request) (*http.Response, error) {
	r.req = req

	return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

func newTestClientOptions(transport policy.Transporter) *service.ClientOptions {
	return withCopySourceAuthPolicy(&service.ClientOptions{ClientOptions: policy.ClientOptions{Transport: transport}})
}

func newTestTokenServiceClient(t *testing.T, transport policy.Transporter) *service.Client {
	client, err := service.NewClient(testServiceURL, staticTokenCredential{}, newTestClientOptions(transport))
	require.NoError(t, err)

	return client
}

func newTestTokenBlockBlobClient(t *testing.T, transport policy.Transporter) *blockblob.Client {
	return newTestTokenServiceClient(t, transport).NewContainerClient("container").NewBlockBlobClient("dst")
}

func testBlockID() string {
	return base64.StdEncoding.EncodeToString([]byte("block"))
}

// headerValues returns the values of every header key matching the given key, ignoring case, so duplicate headers with
// different cases are caught.
func headerValues(header http.Header, key string) []string {
	var values []string

	for k, v := range header {
		if strings.EqualFold(k, key) {
			values = append(values, v...)
		}
	}

	return values
}

// TestClientUploadPartCopyTokenCredential uses the real SDK (only the network is faked) to check that 'UploadPartCopy'
// works with a token credential, as used by e.g. managed identities.
//
// 'UploadPartCopy' asks Azure to copy the source blob, which Azure must be allowed to read. With a shared key we sign
// a SAS into the source URL. A token credential can't sign a SAS, so instead we send the plain URL, and authorize the
// source by sending the request's token in the 'x-ms-copy-source-authorization' header (see 'copySourceAuthPolicy').
func TestClientUploadPartCopyTokenCredential(t *testing.T) {
	var (
		transport = &recordingTransport{}
		client    = NewClient(ClientOptions{Client: newTestTokenServiceClient(t, transport)})
	)

	_, err := client.UploadPartCopy(context.Background(), objcli.UploadPartCopyOptions{
		DestinationBucket: "container",
		UploadID:          objcli.NoUploadID,
		DestinationKey:    "dst",
		SourceBucket:      "container",
		SourceKey:         "src",
		Number:            objcli.NoPartNumber,
	})

	// For token credentials, the SDK fails to create a SAS with 'bloberror.MissingSharedKeyCredential', which
	// 'getSASURL' checks for. If this fails with "failed to get SAS URL", the SDK has changed that error, so all copies
	// using token credentials fail.
	require.NoError(t, err)

	// The copy source should be the source blob's URL.
	require.Equal(t, []string{testSourceURL}, headerValues(transport.req.Header, "x-ms-copy-source"))

	// The policy should copy the request's 'Authorization' header ("Bearer <token>"). If this is missing, the policy
	// didn't detect the copy or didn't find a token, either because it no longer runs after the SDK's authentication
	// policy, or because the SDK no longer sets 'x-ms-copy-source' using a lower-case key.
	require.Equal(t, []string{"Bearer token"}, headerValues(transport.req.Header, "x-ms-copy-source-authorization"))
}

// TestCopySourceAuthPolicyOverwritesExistingAuthorization checks that the policy replaces an existing
// 'x-ms-copy-source-authorization' header, rather than keeping it or adding a second one.
//
// This matters when the SDK re-sends a request with a new token (e.g. after Azure rejected the old one): the header
// still holds the old token from the first attempt, and must be updated to the new one.
//
// To simulate this, the header is set to "Bearer other" before the policy runs, by passing it as the
// 'CopySourceAuthorization' option (which makes the SDK set the header).
func TestCopySourceAuthPolicyOverwritesExistingAuthorization(t *testing.T) {
	var (
		transport = &recordingTransport{}
		client    = newTestTokenBlockBlobClient(t, transport)
	)

	_, err := client.StageBlockFromURL(
		context.Background(),
		testBlockID(),
		testSourceURL,
		&blockblob.StageBlockFromURLOptions{CopySourceAuthorization: ptr.To("Bearer other")},
	)
	require.NoError(t, err)

	// Only the request's own token should remain. If the result is:
	//   - ["Bearer other"]: the policy kept the old value
	//   - two values: the policy added a second header instead of replacing the existing one (e.g. because the SDK now
	//     uses a different case for the header key)
	require.Equal(t, []string{"Bearer token"}, headerValues(transport.req.Header, "x-ms-copy-source-authorization"))
}

func TestWithCopySourceAuthPolicyNilOptions(t *testing.T) {
	require.Equal(t, []policy.Policy{copySourceAuthPolicy{}}, withCopySourceAuthPolicy(nil).PerRetryPolicies)
}
