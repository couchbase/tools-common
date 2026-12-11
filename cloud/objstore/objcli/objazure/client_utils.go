package objazure

import (
	"fmt"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"

	"github.com/couchbase/tools-common/cloud/v9/objstore/objerr"
)

const (
	azureAccountName    = "accountname"
	azureAccountKey     = "accountkey"
	azureBlobEndpoint   = "blobendpoint"
	azureEndpointSuffix = "endpointsuffix"
)

// ServiceClientOptions encapsulates the options available when creating an Azure service client using
// 'GetServiceClient'.
type ServiceClientOptions struct {
	// AccountName is the name of the storage account, it's used for shared key authentication and to construct the
	// service URL.
	//
	// NOTE: When omitted it's sourced from the environment (either 'AZURE_STORAGE_ACCOUNT' or an Azure style
	// connection string).
	AccountName string

	// AccountKey is the access key for the storage account given by 'AccountName', it's used only for shared key
	// authentication.
	//
	// NOTE: When omitted it's sourced from the environment (either 'AZURE_STORAGE_KEY' or an Azure style
	// connection string).
	AccountKey string

	// ClientID is the client ID of a user-assigned managed identity.
	//
	// NOTE: When omitted it's sourced from the 'AZURE_CLIENT_ID' environment variable.
	ClientID string

	// Endpoint is the URL which should be used when communicating with the Azure storage service.
	//
	// NOTE: When omitted the account name is used to construct the endpoint.
	Endpoint string

	// ClientOptions are the SDK level options used when creating the service client.
	ClientOptions *service.ClientOptions
}

// GetServiceClient returns the Azure Service Client that facilitates all the necessary interactions with the Azure
// blob storage.
func GetServiceClient(options ServiceClientOptions) (*service.Client, error) {
	serviceURL, err := getServiceURL(options.Endpoint, options.AccountName)
	if err != nil {
		return nil, fmt.Errorf("failed to get service URL: %w", err)
	}

	client, err := getServiceClientWithStaticCredentials(
		serviceURL,
		options.AccountName,
		options.AccountKey,
		options.ClientOptions,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get service client with static credentials: %w", err)
	}

	if client != nil {
		return client, nil
	}

	client, err = getServiceClientWithTokenCredential(serviceURL, options.ClientID, options.ClientOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to get service client with token credential: %w", err)
	}

	return client, nil
}

// getServiceClientWithStaticCredentials attempts to create an Azure Service Client with static credentials. In case it
// fails to find any static credentials, instead of failing we proceed to try to create a Service Client with a token
// credential.
func getServiceClientWithStaticCredentials(serviceURL, accountName, accountKey string,
	options *service.ClientOptions,
) (*service.Client, error) {
	credentials, err := getStaticCredentials(accountName, accountKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get static credentials: %w", handleCredsError(err))
	}

	if credentials == nil {
		return nil, nil
	}

	client, err := service.NewClientWithSharedKeyCredential(serviceURL, credentials, options)
	if err != nil {
		return nil, err // Purposefully not wrapped
	}

	return client, nil
}

// ClientSecretServiceClientOptions encapsulates the options available when creating an Azure service client using
// 'GetServiceClientWithClientSecret'.
type ClientSecretServiceClientOptions struct {
	// AccountName is the name of the storage account which we'll be interacting with, it's only used to construct the
	// service URL.
	//
	// NOTE: When omitted it's sourced from the environment (either 'AZURE_STORAGE_ACCOUNT' or an Azure style
	// connection string). It is required when no endpoint is provided.
	AccountName string

	// Endpoint is the URL which should be used when communicating with the Azure storage service.
	//
	// NOTE: When omitted the account name is used to construct the endpoint.
	Endpoint string

	// ClientOptions are the SDK level options used when creating the service client.
	ClientOptions *service.ClientOptions
}

// GetServiceClientWithClientSecret creates a service client that authenticates using Azure AD client secret
// credentials (tenant ID, client ID, client secret). Unlike GetServiceClient, this bypasses shared key and
// environment-based credential chains entirely.
func GetServiceClientWithClientSecret(
	tenantID, clientID, clientSecret string, options ClientSecretServiceClientOptions,
) (*service.Client, error) {
	serviceURL, err := getServiceURL(options.Endpoint, options.AccountName)
	if err != nil {
		return nil, fmt.Errorf("failed to get service URL: %w", err)
	}

	cred, err := azidentity.NewClientSecretCredential(tenantID, clientID, clientSecret, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create client secret credential: %w", err)
	}

	client, err := service.NewClient(serviceURL, cred, withCopySourceAuthPolicy(options.ClientOptions))
	if err != nil {
		return nil, fmt.Errorf("failed to create azure service client: %w", err)
	}

	return client, nil
}

// getServiceClientWithTokenCredential attempts to create an Azure Service Client with a token credential, this will
// auth by:
//
//	a) Service principal (1. with secret, 2. with certificate, 3. username and password)
//	b) Managed identity
//
// Despite the credential trying all of these methods, we do not support authentication using Service principal with
// username and password.
func getServiceClientWithTokenCredential(
	serviceURL string,
	clientID string,
	options *service.ClientOptions,
) (*service.Client, error) {
	credential, err := NewTokenCredential(clientID)
	if err != nil {
		return nil, err
	}

	client, err := service.NewClient(serviceURL, credential, withCopySourceAuthPolicy(options))
	if err != nil {
		return nil, err // Purposefully not wrapped
	}

	return client, nil
}

// getServiceURL returns the URL which should be used when communicating with the Azure storage service.
func getServiceURL(endpoint, accountName string) (string, error) {
	if endpoint != "" {
		return endpoint, nil
	}

	values := getConnectionStringValues()

	if values != nil && values[azureBlobEndpoint] != "" {
		return values[azureBlobEndpoint], nil
	}

	account, err := azureGetAccount(accountName)
	if err != nil {
		return "", err // Purposefully not wrapped
	}

	suffix := "core.windows.net"
	if values != nil && values[azureEndpointSuffix] != "" {
		suffix = values[azureEndpointSuffix]
	}

	return fmt.Sprintf("https://%s.blob.%s", account, suffix), nil
}

// azureGetAccount returns the account name which should be used when authenticating to Azure, the account name will
// also be used when constructing the endpoint which we use to interact with Azure.
func azureGetAccount(accountName string) (string, error) {
	if accountName != "" {
		return accountName, nil
	}

	if env := os.Getenv("AZURE_STORAGE_ACCOUNT"); env != "" {
		return env, nil
	}

	if values := getConnectionStringValues(); values != nil && values[azureAccountName] != "" {
		return values[azureAccountName], nil
	}

	return "", ErrFailedToDetermineAccountName
}

// getConnectionStringValues reads and parses an Azure style connection string returning a map of the key value pairs.
func getConnectionStringValues() map[string]string {
	cs := os.Getenv("AZURE_STORAGE_CONNECTION_STRING")
	if cs == "" {
		return nil
	}

	values := make(map[string]string)

	for _, kv := range strings.Split(cs, ";") {
		idx := strings.IndexByte(kv, '=')
		if idx <= 0 {
			continue
		}

		values[strings.TrimSpace(strings.ToLower(kv[:idx]))] = strings.TrimSpace(kv[idx+1:])
	}

	return values
}

// getStaticCredentials attempts to create static credentials using the client options or the environment. Returns
// <nil>, <nil> in the event that no static credentials were found.
func getStaticCredentials(accountName, accountKey string) (*azblob.SharedKeyCredential, error) {
	if accountName != "" && accountKey != "" {
		return azblob.NewSharedKeyCredential(accountName, accountKey)
	}

	return getStaticCredentialsFromEnv()
}

// getStaticCredentialsFromEnv attempts to create static credentials using the environment. Returns <nil>, <nil> in the
// event that no static credentials were found.
//
// NOTE: Searches for singular environment variables as well as an Azure style connection string.
func getStaticCredentialsFromEnv() (*azblob.SharedKeyCredential, error) {
	name, key := os.Getenv("AZURE_STORAGE_ACCOUNT"), os.Getenv("AZURE_STORAGE_KEY")
	if name != "" && key != "" {
		return azblob.NewSharedKeyCredential(name, key)
	}

	values := getConnectionStringValues()
	if values != nil && values[azureAccountName] != "" && values[azureAccountKey] != "" {
		return azblob.NewSharedKeyCredential(values[azureAccountName], values[azureAccountKey])
	}

	return nil, nil
}

// handleCredsError converts the given error (returned from fetching the credentials) into a more user friendly error
// where possible.
func handleCredsError(err error) error {
	if bloberror.HasCode(err, bloberror.AuthenticationFailed) {
		return objerr.ErrUnauthenticated
	}

	if bloberror.HasCode(err, bloberror.AuthorizationFailure) {
		return objerr.ErrUnauthorized
	}

	// This isn't a status code we plan to handle manually, return the complete error
	return err
}
