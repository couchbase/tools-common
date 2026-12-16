package objgcp

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"

	"github.com/couchbase/tools-common/cloud/v9/objstore/objcli"
	"github.com/couchbase/tools-common/cloud/v9/objstore/objerr"
	"github.com/couchbase/tools-common/cloud/v9/objstore/objval"
	"github.com/couchbase/tools-common/types/v2/ptr"
	"github.com/couchbase/tools-common/types/v2/timeprovider"
)

func TestNewClient(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.Equal(
		t,
		&Client{
			serviceAPI:   serviceClient{c: &storage.Client{}},
			logger:       logger,
			timeProvider: timeprovider.CurrentTimeProvider{},
		},
		NewClient(ClientOptions{&storage.Client{}, logger, nil}),
	)
}

func TestClientProvider(t *testing.T) {
	require.Equal(t, objval.ProviderGCP, (&Client{}).Provider())
}

func TestClientGetObject(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mrAPI = &mockReaderAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On(
		"NewRangeReader",
		mock.Anything,
		mock.MatchedBy(func(offset int64) bool { return offset == 0 }),
		mock.MatchedBy(func(length int64) bool { return length == -1 }),
	).Return(mrAPI, nil)

	oattrs := &storage.ObjectAttrs{
		Metadata: map[string]string{"FOO": "bar"},
	}

	moAPI.On("Attrs", mock.Anything).Return(oattrs, nil)

	rattrs := storage.ReaderObjectAttrs{
		Size:         42,
		LastModified: (time.Time{}).Add(24 * time.Hour),
	}

	mrAPI.On("Attrs", mock.Anything).Return(rattrs, nil)

	client := &Client{serviceAPI: msAPI}

	object, err := client.GetObject(context.Background(), objcli.GetObjectOptions{
		Bucket: "bucket",
		Key:    "key",
	})
	require.NoError(t, err)

	expected := &objval.Object{
		ObjectAttrs: objval.ObjectAttrs{
			Key:          "key",
			Size:         ptr.To[int64](42),
			LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
			Metadata:     map[string]string{"foo": "bar"},
		},
		Body: mrAPI,
	}

	require.Equal(t, expected, object)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "NewRangeReader", 1)

	mrAPI.AssertExpectations(t)
	mrAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientGetObjectWithByteRange(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mrAPI = &mockReaderAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On(
		"NewRangeReader",
		mock.Anything,
		mock.MatchedBy(func(offset int64) bool { return offset == 64 }),
		mock.MatchedBy(func(length int64) bool { return length == 65 }),
	).Return(mrAPI, nil)

	oattrs := &storage.ObjectAttrs{
		Metadata: map[string]string{"FOO": "bar"},
	}

	moAPI.On("Attrs", mock.Anything).Return(oattrs, nil)

	rattrs := storage.ReaderObjectAttrs{
		Size:         64,
		LastModified: (time.Time{}).Add(24 * time.Hour),
	}

	mrAPI.On("Attrs", mock.Anything).Return(rattrs, nil)

	client := &Client{serviceAPI: msAPI}

	object, err := client.GetObject(context.Background(), objcli.GetObjectOptions{
		Bucket:    "bucket",
		Key:       "key",
		ByteRange: &objval.ByteRange{Start: 64, End: 128},
	})
	require.NoError(t, err)

	expected := &objval.Object{
		ObjectAttrs: objval.ObjectAttrs{
			Key:          "key",
			Size:         ptr.To[int64](64),
			LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
			Metadata:     map[string]string{"foo": "bar"},
		},
		Body: mrAPI,
	}

	require.Equal(t, expected, object)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "NewRangeReader", 1)

	mrAPI.AssertExpectations(t)
	mrAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientGetObjectWithInvalidByteRange(t *testing.T) {
	client := &Client{}

	_, err := client.GetObject(context.Background(), objcli.GetObjectOptions{
		Bucket:    "bucket",
		Key:       "key",
		ByteRange: &objval.ByteRange{Start: 128, End: 64},
	})

	var invalidByteRange *objval.InvalidByteRangeError

	require.ErrorAs(t, err, &invalidByteRange)
}

func TestClientGetObjectVersionID(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mrAPI = &mockReaderAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Generation", mock.MatchedBy(func(gen int64) bool { return gen == 1234 })).Return(moAPI)

	moAPI.On(
		"NewRangeReader",
		mock.Anything,
		mock.MatchedBy(func(offset int64) bool { return offset == 0 }),
		mock.MatchedBy(func(length int64) bool { return length == -1 }),
	).Return(mrAPI, nil)

	oattrs := &storage.ObjectAttrs{
		Metadata: map[string]string{"FOO": "bar"},
	}

	moAPI.On("Attrs", mock.Anything).Return(oattrs, nil)

	rattrs := storage.ReaderObjectAttrs{
		Size:         42,
		LastModified: (time.Time{}).Add(24 * time.Hour),
		Generation:   1234,
	}

	mrAPI.On("Attrs", mock.Anything).Return(rattrs, nil)

	client := &Client{serviceAPI: msAPI}

	object, err := client.GetObject(context.Background(), objcli.GetObjectOptions{
		Bucket:    "bucket",
		Key:       "key",
		VersionID: "1234",
	})
	require.NoError(t, err)

	expected := &objval.Object{
		ObjectAttrs: objval.ObjectAttrs{
			Key:          "key",
			Size:         ptr.To[int64](42),
			LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
			VersionID:    "1234",
			CAS:          "1234",
			Metadata:     map[string]string{"foo": "bar"},
		},
		Body: mrAPI,
	}

	require.Equal(t, expected, object)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Generation", 1)
	moAPI.AssertNumberOfCalls(t, "NewRangeReader", 1)

	mrAPI.AssertExpectations(t)
	mrAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientGetObjectAttrs(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	output := &storage.ObjectAttrs{
		Name:     "key",
		Etag:     "etag",
		Size:     5,
		Updated:  (time.Time{}).Add(24 * time.Hour),
		Metadata: map[string]string{"FOO": "bar"},
	}

	moAPI.On("Attrs", mock.Anything).Return(output, nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.GetObjectAttrs(context.Background(), objcli.GetObjectAttrsOptions{
		Bucket: "bucket",
		Key:    "key",
	})
	require.NoError(t, err)

	expected := &objval.ObjectAttrs{
		Key:          "key",
		ETag:         ptr.To("etag"),
		Size:         ptr.To[int64](5),
		LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
		Metadata:     map[string]string{"foo": "bar"},
	}

	require.Equal(t, expected, attrs)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientGetObjectAttrsVersionID(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Generation", mock.MatchedBy(func(gen int64) bool { return gen == 1234 })).Return(moAPI)

	output := &storage.ObjectAttrs{
		Name:       "key",
		Etag:       "etag",
		Size:       5,
		Updated:    (time.Time{}).Add(24 * time.Hour),
		Generation: 1234,
	}

	moAPI.On("Attrs", mock.Anything).Return(output, nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.GetObjectAttrs(context.Background(), objcli.GetObjectAttrsOptions{
		Bucket:    "bucket",
		Key:       "key",
		VersionID: "1234",
	})
	require.NoError(t, err)

	expected := &objval.ObjectAttrs{
		Key:          "key",
		ETag:         ptr.To("etag"),
		Size:         ptr.To[int64](5),
		LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
		VersionID:    "1234",
		CAS:          "1234",
		Metadata:     make(map[string]string),
	}

	require.Equal(t, expected, attrs)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Generation", 1)
	moAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientGetObjectAttrsLockData(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	now := time.Now()

	output := &storage.ObjectAttrs{
		Name:    "key",
		Etag:    "etag",
		Size:    5,
		Updated: (time.Time{}).Add(24 * time.Hour),
		Retention: &storage.ObjectRetention{
			RetainUntil: now,
			Mode:        "Locked",
		},
	}

	moAPI.On("Attrs", mock.Anything).Return(output, nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.GetObjectAttrs(context.Background(), objcli.GetObjectAttrsOptions{
		Bucket: "bucket",
		Key:    "key",
	})
	require.NoError(t, err)

	expected := &objval.ObjectAttrs{
		Key:            "key",
		ETag:           ptr.To("etag"),
		Size:           ptr.To[int64](5),
		LastModified:   ptr.To((time.Time{}).Add(24 * time.Hour)),
		LockType:       objval.LockTypeCompliance,
		LockExpiration: &now,
		Metadata:       make(map[string]string),
	}

	require.Equal(t, expected, attrs)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientPutObject(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	fn4 := func(metadata map[string]string) bool {
		return reflect.DeepEqual(metadata, map[string]string{"foo": "bar"})
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn4))

	mwAPI.On("Write", mock.MatchedBy(fn3)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
		Metadata:   map[string]string{"FOO": "bar"},
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.PutObject(context.Background(), objcli.PutObjectOptions{
		Bucket:   "bucket",
		Key:      "key",
		Body:     strings.NewReader("value"),
		Metadata: map[string]string{"FOO": "bar"},
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.Equal(t, map[string]string{"foo": "bar"}, attrs.Metadata)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientPutObjectIfAbsent(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("If", mock.MatchedBy(func(conds storage.Conditions) bool { return conds.DoesNotExist })).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	fn4 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn4))

	mwAPI.On("Write", mock.MatchedBy(fn3)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.PutObject(context.Background(), objcli.PutObjectOptions{
		Bucket:       "bucket",
		Key:          "key",
		Body:         strings.NewReader("value"),
		Precondition: objcli.OperationPreconditionOnlyIfAbsent,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "If", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientPutObjectIfMatch(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("If", mock.MatchedBy(func(conds storage.Conditions) bool {
		return conds.GenerationMatch == 1
	})).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	fn4 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn4))

	mwAPI.On("Write", mock.MatchedBy(fn3)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.PutObject(context.Background(), objcli.PutObjectOptions{
		Bucket:           "bucket",
		Key:              "key",
		Body:             strings.NewReader("value"),
		Precondition:     objcli.OperationPreconditionIfMatch,
		PreconditionData: "1",
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientPutObjectWithLockPeriod(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	expectedLock := objcli.NewComplianceLock(time.Now().AddDate(0, 0, 5))

	mwAPI.On("SetLock", mock.MatchedBy(func(l *objcli.ObjectLock) bool { return l == expectedLock })).Return(nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	fn4 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn4))

	mwAPI.On("Write", mock.MatchedBy(fn3)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.PutObject(context.Background(), objcli.PutObjectOptions{
		Bucket: "bucket",
		Key:    "key",
		Body:   strings.NewReader("value"),
		Lock:   expectedLock,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "SetLock", 1)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientAppendToObjectNotFoundOrEmpty(t *testing.T) {
	type test struct {
		name  string
		attrs *storage.ObjectAttrs
		err   error
	}

	tests := []*test{
		{
			name: "NotFound",
			err:  storage.ErrObjectNotExist,
		},
		{
			name:  "Empty",
			attrs: &storage.ObjectAttrs{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var (
				msAPI = &mockServiceAPI{}
				mbAPI = &mockBucketAPI{}
				moAPI = &mockObjectAPI{}
				mwAPI = &mockWriterAPI{}
			)

			msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool {
				return bucket == "bucket"
			})).Return(mbAPI)

			mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

			moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
				return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
			})).Return(moAPI)

			moAPI.On("Attrs", mock.Anything).Return(test.attrs, test.err)
			moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

			mwAPI.On("SendMetadata", mock.Anything)
			mwAPI.On("SendMD5", mock.Anything)
			mwAPI.On("SendCRC", mock.Anything)

			fn1 := func(data []byte) bool {
				return bytes.Equal(data, []byte("value"))
			}

			mwAPI.On("Write", mock.MatchedBy(fn1)).Return(5, nil)

			mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
				Etag:       "asd",
				Size:       10,
				Updated:    time.Now(),
				Generation: 123,
			})

			mwAPI.On("Close").Return(nil)

			client := &Client{serviceAPI: msAPI}

			attrs, err := client.AppendToObject(context.Background(), objcli.AppendToObjectOptions{
				Bucket: "bucket",
				Key:    "key",
				Body:   strings.NewReader("value"),
			})
			require.NoError(t, err)

			require.Equal(t, "key", attrs.Key)
			require.Equal(t, int64(10), *attrs.Size)
			require.Equal(t, "asd", *attrs.ETag)
			require.Equal(t, "123", attrs.VersionID)
			require.True(t, time.Now().After(*attrs.LastModified))

			msAPI.AssertExpectations(t)
			msAPI.AssertNumberOfCalls(t, "Bucket", 2)

			mbAPI.AssertExpectations(t)
			mbAPI.AssertNumberOfCalls(t, "Object", 2)

			moAPI.AssertExpectations(t)
			moAPI.AssertNumberOfCalls(t, "Retryer", 1)
			moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

			mwAPI.AssertExpectations(t)
			mwAPI.AssertNumberOfCalls(t, "Write", 1)
			mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
			mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
			mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
			mwAPI.AssertNumberOfCalls(t, "Close", 1)
		})
	}
}

func TestClientAppendToObjectUsingObjectComposition(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
		mcAPI = &mockComposeAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(
		func(key string) bool { return key == "key" || strings.HasPrefix(key, "key-") },
	)).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Attrs", mock.Anything).Return(&storage.ObjectAttrs{Size: 5}, nil)
	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	mwAPI.On("SendMetadata", mock.Anything)
	mwAPI.On("SendMD5", mock.Anything)
	mwAPI.On("SendCRC", mock.Anything)

	fn1 := func(data []byte) bool { return bytes.Equal(data, []byte("value")) }

	mwAPI.On("Write", mock.MatchedBy(fn1)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	fn2 := func(_ objectAPI) bool { return true }

	moAPI.On("ComposerFrom", mock.MatchedBy(fn2), mock.MatchedBy(fn2)).Return(mcAPI)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	}, nil)

	moAPI.On("Delete", mock.Anything).Return(nil)

	moAPI.On("Generation", mock.Anything).Return(moAPI)

	client := &Client{serviceAPI: msAPI}

	attrs, err := client.AppendToObject(context.Background(), objcli.AppendToObjectOptions{
		Bucket: "bucket",
		Key:    "key",
		Body:   strings.NewReader("value"),
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 6)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 6)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Attrs", 1)
	moAPI.AssertNumberOfCalls(t, "Retryer", 3)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)
	moAPI.AssertNumberOfCalls(t, "ComposerFrom", 1)
	moAPI.AssertNumberOfCalls(t, "Delete", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)

	mcAPI.AssertExpectations(t)
	mcAPI.AssertNumberOfCalls(t, "Run", 1)
}

// Previously a non "not found" error from 'GetObjectAttrs' would cause a panic. This test checks we just return an
// error.
//
// See MB-72688
func TestClientAppendToObjectHandleError(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool {
		return bucket == "bucket"
	})).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Attrs", mock.Anything).Return(nil, assert.AnError)

	client := &Client{serviceAPI: msAPI}

	_, err := client.AppendToObject(context.Background(), objcli.AppendToObjectOptions{
		Bucket: "bucket",
		Key:    "key",
		Body:   strings.NewReader("value"),
	})
	require.Error(t, err)
}

func TestClientDeleteObjects(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key") })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	err := client.DeleteObjects(context.Background(), objcli.DeleteObjectsOptions{
		Bucket: "bucket",
		Keys:   []string{"key1", "key2", "key3"},
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 3)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 3)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 3)
	moAPI.AssertNumberOfCalls(t, "Delete", 3)
}

func TestClientDeleteObjectVersions(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	moAPI.On("Generation", mock.MatchedBy(func(gen int64) bool { return gen == 1 || gen == 2 })).Return(moAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key") })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	err := client.DeleteObjectVersions(context.Background(), objcli.DeleteObjectVersionsOptions{
		Bucket: "bucket",
		Versions: []objval.ObjectVersion{
			{Key: "key1", VersionID: "1"},
			{Key: "key1", VersionID: "2"},
			{Key: "key2", VersionID: "1"},
			{Key: "key2", VersionID: "2"},
			{Key: "key3", VersionID: "1"},
			{Key: "key3", VersionID: "2"},
		},
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 6)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 6)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Generation", 6)
	moAPI.AssertNumberOfCalls(t, "Retryer", 6)
	moAPI.AssertNumberOfCalls(t, "Delete", 6)
}

func TestClientDeleteDirectory(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.Anything).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key1",
		Size:    64,
		Updated: (time.Time{}).Add(24 * time.Hour),
	}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key2",
		Size:    128,
		Updated: (time.Time{}).Add(48 * time.Hour),
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	err := client.DeleteDirectory(context.Background(), objcli.DeleteDirectoryOptions{
		Bucket: "bucket",
		Prefix: "prefix",
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 3)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 2)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 3)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 2)
	moAPI.AssertNumberOfCalls(t, "Delete", 2)
}

func TestClientDeleteDirectoryVersions(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.Anything).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Generation", mock.Anything).Return(moAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:       "/path/to/key1",
		Size:       64,
		Updated:    (time.Time{}).Add(24 * time.Hour),
		Generation: 1,
	}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:       "/path/to/key2",
		Size:       128,
		Updated:    (time.Time{}).Add(48 * time.Hour),
		Generation: 1,
	}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:       "/path/to/key2",
		Size:       128,
		Updated:    (time.Time{}).Add(48 * time.Hour),
		Generation: 2,
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	err := client.DeleteDirectory(context.Background(), objcli.DeleteDirectoryOptions{
		Bucket:   "bucket",
		Prefix:   "prefix",
		Versions: true,
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 4)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 3)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 4)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 3)
	moAPI.AssertNumberOfCalls(t, "Generation", 3)
	moAPI.AssertNumberOfCalls(t, "Delete", 3)
}

func TestClientIterateObjects(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Delimiter == "delimiter" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	miAPI.On("Next").Return(nil, iterator.Done)

	client := &Client{serviceAPI: msAPI}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 1)
}

func TestClientIterateObjectsVersions(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" &&
			query.Delimiter == "delimiter" &&
			query.Projection == storage.ProjectionNoACL &&
			query.Versions
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	miAPI.On("Next").Return(nil, iterator.Done)

	client := &Client{serviceAPI: msAPI}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
		Versions:  true,
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 1)
}

func TestClientIterateObjectsVersionsDeleteMarkers(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key1",
		Size:    64,
		Created: (time.Time{}).Add(time.Hour),
		Deleted: (time.Time{}).Add(24 * time.Hour),
	}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key2",
		Size:    64,
		Created: (time.Time{}).Add(time.Hour),
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	var (
		client        = &Client{serviceAPI: msAPI}
		objects       int
		deleteMarkers int
	)

	fn := func(attrs *objval.ObjectAttrs) error {
		if attrs.IsDeleteMarker {
			deleteMarkers++
		} else {
			objects++
		}

		return nil
	}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
		Versions:  true,
		Func:      fn,
	})
	require.NoError(t, err)
	require.Equal(t, 1, deleteMarkers)
	require.Equal(t, 2, objects)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 3)
}

func TestClientIterateObjectsDirectoryStub(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{Prefix: "/path/to/key2"}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key1",
		Size:    64,
		Updated: (time.Time{}).Add(24 * time.Hour),
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	var (
		client  = &Client{serviceAPI: msAPI}
		dirs    int
		objects int
	)

	fn := func(attrs *objval.ObjectAttrs) error {
		if attrs.IsDir() {
			dirs++
		} else {
			objects++
		}

		return nil
	}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
		Func:      fn,
	})
	require.NoError(t, err)
	require.Equal(t, 1, dirs)
	require.Equal(t, 1, objects)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 3)
}

func TestClientIterateObjectsBothIncludeExcludeSupplied(t *testing.T) {
	client := &Client{}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
		Include:   []*regexp.Regexp{},
		Exclude:   []*regexp.Regexp{},
	})
	require.ErrorIs(t, err, objcli.ErrIncludeAndExcludeAreMutuallyExclusive)
}

func TestClientIterateObjectsNotFoundErr(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", "bucket").Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Delimiter == "delimiter" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	miAPI.On("Next").Return(nil, storage.ErrObjectNotExist)

	client := &Client{serviceAPI: msAPI}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
	})
	require.True(t, objerr.IsNotFoundError(err))
}

func TestClientIterateObjectsPropagateUserError(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	fn1 := func(query *storage.Query) bool {
		return query.Prefix == "prefix" && query.Projection == storage.ProjectionNoACL
	}

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(fn1)).Return(miAPI)

	miAPI.On("Next").Return(&storage.ObjectAttrs{}, nil)

	client := &Client{serviceAPI: msAPI}

	err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
		Bucket:    "bucket",
		Prefix:    "prefix",
		Delimiter: "delimiter",
		Func:      func(_ *objval.ObjectAttrs) error { return assert.AnError },
	})

	require.ErrorIs(t, err, assert.AnError)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)

	miAPI.AssertExpectations(t)
	miAPI.AssertNumberOfCalls(t, "Next", 1)
}

func TestClientIterateObjectsWithIncludeExclude(t *testing.T) {
	type test struct {
		name             string
		include, exclude []*regexp.Regexp
		all              []*objval.ObjectAttrs
	}

	tests := []*test{
		{
			name: "All",
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key1",
					Size:         ptr.To[int64](64),
					LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
				},
				{
					Key:          "/path/to/another/key1",
					Size:         ptr.To[int64](128),
					LastModified: ptr.To((time.Time{}).Add(48 * time.Hour)),
				},
				{
					Key:          "/path/to/key2",
					Size:         ptr.To[int64](256),
					LastModified: ptr.To((time.Time{}).Add(72 * time.Hour)),
				},
			},
		},
		{
			name:    "IncludeWithFullPath",
			include: []*regexp.Regexp{regexp.MustCompile(regexp.QuoteMeta("/path/to/key1"))},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key1",
					Size:         ptr.To[int64](64),
					LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
				},
			},
		},
		{
			name:    "IncludeWithBasename",
			include: []*regexp.Regexp{regexp.MustCompile("key1")},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key1",
					Size:         ptr.To[int64](64),
					LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
				},
				{
					Key:          "/path/to/another/key1",
					Size:         ptr.To[int64](128),
					LastModified: ptr.To((time.Time{}).Add(48 * time.Hour)),
				},
			},
		},
		{
			name:    "IncludeMustMatchBasename",
			include: []*regexp.Regexp{regexp.MustCompile("^key1$")},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key1",
					Size:         ptr.To[int64](64),
					LastModified: ptr.To((time.Time{}).Add(24 * time.Hour)),
				},
				{
					Key:          "/path/to/another/key1",
					Size:         ptr.To[int64](128),
					LastModified: ptr.To((time.Time{}).Add(48 * time.Hour)),
				},
			},
		},
		{
			name:    "ExcludeWithFullPath",
			exclude: []*regexp.Regexp{regexp.MustCompile("key1")},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key2",
					Size:         ptr.To[int64](256),
					LastModified: ptr.To((time.Time{}).Add(72 * time.Hour)),
				},
			},
		},
		{
			name:    "ExcludeWithBasename",
			exclude: []*regexp.Regexp{regexp.MustCompile("key1")},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key2",
					Size:         ptr.To[int64](256),
					LastModified: ptr.To((time.Time{}).Add(72 * time.Hour)),
				},
			},
		},
		{
			name:    "ExcludeMustMatchBasename",
			exclude: []*regexp.Regexp{regexp.MustCompile("^key1$")},
			all: []*objval.ObjectAttrs{
				{
					Key:          "/path/to/key2",
					Size:         ptr.To[int64](256),
					LastModified: ptr.To((time.Time{}).Add(72 * time.Hour)),
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var (
				msAPI = &mockServiceAPI{}
				mbAPI = &mockBucketAPI{}
				miAPI = &mockObjectIteratorAPI{}
			)

			msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

			mbAPI.On("Objects", mock.Anything, mock.Anything).Return(miAPI)

			call := miAPI.On("Next").Return(&storage.ObjectAttrs{
				Name:    "/path/to/key1",
				Size:    64,
				Updated: (time.Time{}).Add(24 * time.Hour),
			}, nil)

			call.Repeatability = 1

			call = miAPI.On("Next").Return(&storage.ObjectAttrs{
				Name:    "/path/to/another/key1",
				Size:    128,
				Updated: (time.Time{}).Add(48 * time.Hour),
			}, nil)

			call.Repeatability = 1

			call = miAPI.On("Next").Return(&storage.ObjectAttrs{
				Name:    "/path/to/key2",
				Size:    256,
				Updated: (time.Time{}).Add(72 * time.Hour),
			}, nil)

			call.Repeatability = 1

			miAPI.On("Next").Return(nil, iterator.Done)

			client := &Client{serviceAPI: msAPI}

			var all []*objval.ObjectAttrs

			fn := func(attrs *objval.ObjectAttrs) error {
				all = append(all, attrs)
				return nil
			}

			err := client.IterateObjects(context.Background(), objcli.IterateObjectsOptions{
				Bucket:  "bucket",
				Include: test.include,
				Exclude: test.exclude,
				Func:    fn,
			})
			require.NoError(t, err)
			require.Equal(t, test.all, all)

			msAPI.AssertExpectations(t)
			msAPI.AssertNumberOfCalls(t, "Bucket", 1)

			mbAPI.AssertExpectations(t)
			mbAPI.AssertNumberOfCalls(t, "Objects", 1)

			miAPI.AssertExpectations(t)
			miAPI.AssertNumberOfCalls(t, "Next", 4)
		})
	}
}

func TestClientCreateMultipartUpload(t *testing.T) {
	client := &Client{}

	id, err := client.CreateMultipartUpload(context.Background(), objcli.CreateMultipartUploadOptions{
		Bucket: "bucket",
		Key:    "key",
	})
	require.NoError(t, err)
	require.NotEmpty(t, id)
}

func TestClientListParts(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(
		func(query *storage.Query) bool { return query.Prefix == "key-mpu-id" },
	)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "key-mpu-id-uuid1",
		Size:    64,
		Updated: (time.Time{}).Add(24 * time.Hour),
	}, nil)

	call.Repeatability = 1

	call = miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "key-mpu-id-uuid2",
		Size:    128,
		Updated: (time.Time{}).Add(48 * time.Hour),
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	client := &Client{serviceAPI: msAPI}

	parts, err := client.ListParts(context.Background(), objcli.ListPartsOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
	})
	require.NoError(t, err)

	expected := []objval.Part{
		{ID: "{\"key\":\"key-mpu-id-uuid1\"}", Size: 64},
		{ID: "{\"key\":\"key-mpu-id-uuid2\"}", Size: 128},
	}
	require.Equal(t, expected, parts)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Objects", 1)
}

func TestClientListPartsMatchesUploadPart(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
		miAPI = &mockObjectIteratorAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key-mpu-id-") })).
		Return(moAPI)

	moAPI.On("Retryer", mock.Anything).Return(moAPI)
	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	mwAPI.On("SendMD5", mock.Anything)
	mwAPI.On("SendCRC", mock.Anything)
	mwAPI.On("SendMetadata", mock.Anything)
	mwAPI.On("Write", mock.Anything).Return(5, nil)
	mwAPI.On("Close").Return(nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{Generation: 123})

	client := &Client{serviceAPI: msAPI}

	uploaded, err := client.UploadPart(context.Background(), objcli.UploadPartOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Number:   1,
		Body:     strings.NewReader("value"),
	})
	require.NoError(t, err)

	query := &storage.Query{Prefix: "key-mpu-id", Delimiter: "/", Projection: storage.ProjectionNoACL}
	require.NoError(t, query.SetAttrSelection([]string{"Name", "Etag", "Size", "Updated", "Retention", "Generation"}))

	mbAPI.On("Objects", mock.Anything, query).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:       parsePartID(uploaded.ID).Key,
		Size:       5,
		Generation: 123,
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	listed, err := client.ListParts(context.Background(), objcli.ListPartsOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
	})
	require.NoError(t, err)
	require.Len(t, listed, 1)

	require.Equal(t, uploaded.ID, listed[0].ID)
	require.Equal(t, "123", parsePartID(listed[0].ID).VersionID)
	require.Equal(t, uploaded.Size, listed[0].Size)

	msAPI.AssertExpectations(t)
	mbAPI.AssertExpectations(t)
	moAPI.AssertExpectations(t)
	mwAPI.AssertExpectations(t)
	miAPI.AssertExpectations(t)
}

func TestClientUploadPart(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key-") })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn3))

	fn4 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	mwAPI.On("Write", mock.MatchedBy(fn4)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:    "asd",
		Size:    10,
		Updated: time.Now(),
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	part, err := client.UploadPart(context.Background(), objcli.UploadPartOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Number:   42,
		Body:     strings.NewReader("value"),
	})
	require.NoError(t, err)

	partID := parsePartID(part.ID)

	require.True(t, strings.HasPrefix(partID.Key, "key-"))

	require.Empty(t, partID.VersionID)

	require.Equal(t, 42, part.Number)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientUploadPartWithVersioning(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key-") })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn3))

	fn4 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	mwAPI.On("Write", mock.MatchedBy(fn4)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	part, err := client.UploadPart(context.Background(), objcli.UploadPartOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Number:   42,
		Body:     strings.NewReader("value"),
	})
	require.NoError(t, err)

	partID := parsePartID(part.ID)

	require.True(t, strings.HasPrefix(partID.Key, "key-"))

	require.NotEmpty(t, partID.VersionID)

	require.Equal(t, 42, part.Number)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientUploadPartIfAbsentAndLocked(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mwAPI = &mockWriterAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return strings.HasPrefix(key, "key-") })).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("If", mock.MatchedBy(func(conds storage.Conditions) bool { return conds.DoesNotExist })).Return(moAPI)

	moAPI.On("NewWriter", mock.Anything).Return(mwAPI, nil)

	expectedLock := objcli.NewComplianceLock(time.Now().AddDate(0, 0, 5))

	mwAPI.On("SetLock", mock.MatchedBy(func(l *objcli.ObjectLock) bool { return l == expectedLock })).Return(nil)

	fn1 := func(sum []byte) bool {
		expected := md5.Sum([]byte("value"))

		return bytes.Equal(sum, expected[:])
	}

	mwAPI.On("SendMD5", mock.MatchedBy(fn1))

	fn2 := func(sum uint32) bool {
		hasher := crc32.New(crc32.MakeTable(crc32.Castagnoli))
		hasher.Write([]byte("value"))

		return sum == hasher.Sum32()
	}

	mwAPI.On("SendCRC", mock.MatchedBy(fn2))

	fn3 := func(map[string]string) bool {
		return true
	}

	mwAPI.On("SendMetadata", mock.MatchedBy(fn3))

	fn4 := func(data []byte) bool {
		return bytes.Equal(data, []byte("value"))
	}

	mwAPI.On("Write", mock.MatchedBy(fn4)).Return(5, nil)

	mwAPI.On("Attrs").Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	})

	mwAPI.On("Close").Return(nil)

	client := &Client{serviceAPI: msAPI}

	part, err := client.UploadPart(context.Background(), objcli.UploadPartOptions{
		Bucket:       "bucket",
		UploadID:     "id",
		Key:          "key",
		Number:       42,
		Body:         strings.NewReader("value"),
		Precondition: objcli.OperationPreconditionOnlyIfAbsent,
		Lock:         expectedLock,
	})
	require.NoError(t, err)

	partID := parsePartID(part.ID)

	require.True(t, strings.HasPrefix(partID.Key, "key-"))

	require.Equal(t, 42, part.Number)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "If", 1)
	moAPI.AssertNumberOfCalls(t, "NewWriter", 1)

	mwAPI.AssertExpectations(t)
	mwAPI.AssertNumberOfCalls(t, "SetLock", 1)
	mwAPI.AssertNumberOfCalls(t, "Write", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMetadata", 1)
	mwAPI.AssertNumberOfCalls(t, "SendMD5", 1)
	mwAPI.AssertNumberOfCalls(t, "SendCRC", 1)
	mwAPI.AssertNumberOfCalls(t, "Close", 1)
}

func TestClientUploadPartCopy(t *testing.T) {
	type test struct {
		name    string
		br      *objval.ByteRange
		invalid bool
	}

	tests := []*test{
		{
			name: "NoByteRange",
		},
		{
			name: "ValidByteRange",
			br:   &objval.ByteRange{End: 4},
		},
		{
			name:    "InvalidByteRange",
			br:      &objval.ByteRange{End: 5},
			invalid: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var (
				msAPI  = &mockServiceAPI{}
				msbAPI = &mockBucketAPI{}
				mdbAPI = &mockBucketAPI{}
				msoAPI = &mockObjectAPI{}
				mdoAPI = &mockObjectAPI{}
				mcAPI  = &mockCopierAPI{}
			)

			msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "srcBucket" })).Return(msbAPI)
			msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "dstBucket" })).Return(mdbAPI)

			msbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "srcKey" })).Return(msoAPI)

			mdbAPI.On("Object", mock.MatchedBy(func(key string) bool {
				return strings.HasPrefix(key, "dstKey-mpu-")
			})).Return(mdoAPI)

			mdoAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
				return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
			})).Return(mdoAPI)

			mdoAPI.On("CopierFrom", mock.Anything).Return(mcAPI)

			mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
				Etag:       "asd",
				Size:       10,
				Updated:    time.Now(),
				Generation: 123,
			}, nil)

			output := &storage.ObjectAttrs{
				Name:    "srcKey",
				Etag:    "etag",
				Size:    5,
				Updated: (time.Time{}).Add(24 * time.Hour),
			}

			msoAPI.On("Attrs", mock.Anything).Return(output, nil)

			client := &Client{serviceAPI: msAPI}

			_, err := client.UploadPartCopy(context.Background(), objcli.UploadPartCopyOptions{
				DestinationBucket: "dstBucket",
				UploadID:          "id",
				DestinationKey:    "dstKey",
				SourceBucket:      "srcBucket",
				SourceKey:         "srcKey",
				Number:            1,
				ByteRange:         test.br,
			})
			if test.invalid {
				require.ErrorIs(t, err, objerr.ErrUnsupportedOperation)

				return
			}

			require.NoError(t, err)

			msAPI.AssertExpectations(t)
			msAPI.AssertNumberOfCalls(t, "Bucket", 3)

			msbAPI.AssertExpectations(t)
			msbAPI.AssertNumberOfCalls(t, "Object", 2)

			mdbAPI.AssertExpectations(t)
			msbAPI.AssertNumberOfCalls(t, "Object", 2)

			msoAPI.AssertExpectations(t)
			msoAPI.AssertNumberOfCalls(t, "Attrs", 1)

			mdoAPI.AssertExpectations(t)
			mdoAPI.AssertNumberOfCalls(t, "Retryer", 1)
			mdoAPI.AssertNumberOfCalls(t, "CopierFrom", 1)
		})
	}
}

func TestClientCopyObjectPrecondition(t *testing.T) {
	var (
		msAPI  = &mockServiceAPI{}
		msbAPI = &mockBucketAPI{}
		mdbAPI = &mockBucketAPI{}
		msoAPI = &mockObjectAPI{}
		mdoAPI = &mockObjectAPI{}
		mcAPI  = &mockCopierAPI{}
	)

	msAPI.On("Bucket", "srcBucket").Return(msbAPI)
	msAPI.On("Bucket", "dstBucket").Return(mdbAPI)

	msbAPI.On("Object", "srcKey").Return(msoAPI)
	mdbAPI.On("Object", "dstKey").Return(mdoAPI)

	msoAPI.On("If", storage.Conditions{GenerationMatch: 42}).Return(msoAPI)

	mdoAPI.On("Retryer", mock.Anything).Return(mdoAPI)
	mdoAPI.On("CopierFrom", mock.Anything).Return(mcAPI)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{Generation: 43}, nil)

	client := &Client{serviceAPI: msAPI}

	opts := objcli.CopyObjectOptions{
		DestinationBucket: "dstBucket",
		DestinationKey:    "dstKey",
		SourceBucket:      "srcBucket",
		SourceKey:         "srcKey",
		PreconditionData:  "42",
	}

	_, err := client.CopyObject(context.Background(), opts)
	require.NoError(t, err)

	msoAPI.AssertExpectations(t)
	msoAPI.AssertNumberOfCalls(t, "If", 1)

	// The CAS is an object generation, anything else can't be used
	opts.PreconditionData = "not-a-generation"

	_, err = client.CopyObject(context.Background(), opts)
	require.Error(t, err)

	mcAPI.AssertNumberOfCalls(t, "Run", 1)
}

func TestClientCompleteMultipartUploadOverMaxComposable(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mcAPI = &mockComposeAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(
		func(key string) bool { return key == "key" || strings.HasPrefix(key, "key-") },
	)).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	expected := make([]any, 0, MaxComposable)

	for i := 0; i < MaxComposable; i++ {
		expected = append(expected, mock.Anything)
	}

	moAPI.On("ComposerFrom", expected...).Return(mcAPI)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
		Etag:    "asd",
		Size:    10,
		Updated: time.Now(),
	}, nil)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	parts := make([]objval.Part, 0)

	for i := 1; i < MaxComposable*2+42; i++ {
		parts = append(parts, objval.Part{ID: fmt.Sprintf("{\"key\":\"key-%d\"}", i), Number: i})
	}

	attrs, err := client.CompleteMultipartUpload(context.Background(), objcli.CompleteMultipartUploadOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Parts:    parts,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	mbAPI.AssertExpectations(t)
	moAPI.AssertExpectations(t)
	mcAPI.AssertExpectations(t)
}

func TestClientCompleteMultipartUploadParseIDsWithVersioning(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mcAPI = &mockComposeAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(
		func(key string) bool { return key == "key" || strings.HasPrefix(key, "key-") },
	)).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Generation", mock.MatchedBy(func(gen int64) bool {
		return gen == 123 || gen == 345
	})).Return(moAPI).Times(MaxComposable + 2)

	expected := make([]any, 0, MaxComposable)

	for i := 0; i < MaxComposable+1; i++ {
		expected = append(expected, mock.Anything)
	}

	moAPI.On("ComposerFrom", expected...).Return(mcAPI)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	}, nil)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	parts := make([]objval.Part, 0)

	for i := 0; i < MaxComposable+1; i++ {
		parts = append(parts, objval.Part{ID: fmt.Sprintf("{\"key\":\"key-%d\", \"versionID\":\"345\"}", i), Number: i})
	}

	attrs, err := client.CompleteMultipartUpload(context.Background(), objcli.CompleteMultipartUploadOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Parts:    parts,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	mbAPI.AssertExpectations(t)
	moAPI.AssertExpectations(t)
	mcAPI.AssertExpectations(t)
}

func TestClientCompleteMultipartUploadIfAbsent(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mcAPI = &mockComposeAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(
		func(key string) bool { return key == "key" || strings.HasPrefix(key, "key-") },
	)).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("If", mock.MatchedBy(func(conds storage.Conditions) bool { return conds.DoesNotExist })).Return(moAPI)

	moAPI.On("Generation", int64(123)).Return(moAPI)

	expected := make([]any, 0, MaxComposable)

	for i := 0; i < MaxComposable; i++ {
		expected = append(expected, mock.Anything)
	}

	moAPI.On("ComposerFrom", expected...).Return(mcAPI)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	}, nil)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	parts := make([]objval.Part, 0)

	for i := 1; i < MaxComposable*2+42; i++ {
		parts = append(parts, objval.Part{ID: fmt.Sprintf("{\"key\":\"key-%d\"}", i), Number: i})
	}

	attrs, err := client.CompleteMultipartUpload(context.Background(), objcli.CompleteMultipartUploadOptions{
		Bucket:       "bucket",
		UploadID:     "id",
		Key:          "key",
		Parts:        parts,
		Precondition: objcli.OperationPreconditionOnlyIfAbsent,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	mbAPI.AssertExpectations(t)
	moAPI.AssertExpectations(t)
	mcAPI.AssertExpectations(t)
}

func TestClientCompleteMultipartUploadLocked(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
		mcAPI = &mockComposeAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(
		func(key string) bool { return key == "key" || strings.HasPrefix(key, "key-") },
	)).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Generation", mock.Anything).Return(moAPI)

	expected := make([]any, 0, MaxComposable)

	for i := 0; i < MaxComposable; i++ {
		expected = append(expected, mock.Anything)
	}

	expectedLock := objcli.NewComplianceLock(time.Now().AddDate(0, 0, 5))

	moAPI.On("ComposerFrom", expected...).Return(mcAPI)

	mcAPI.On("SetLock", mock.MatchedBy(func(l *objcli.ObjectLock) bool { return l == expectedLock })).Return(nil)

	mcAPI.On("Run", mock.Anything).Return(&storage.ObjectAttrs{
		Etag:       "asd",
		Size:       10,
		Updated:    time.Now(),
		Generation: 123,
	}, nil)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	parts := make([]objval.Part, 0)

	for i := 1; i < MaxComposable*2+42; i++ {
		parts = append(parts, objval.Part{ID: fmt.Sprintf("{\"key\":\"key-%d\"}", i), Number: i})
	}

	attrs, err := client.CompleteMultipartUpload(context.Background(), objcli.CompleteMultipartUploadOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
		Parts:    parts,
		Lock:     expectedLock,
	})
	require.NoError(t, err)

	require.Equal(t, "key", attrs.Key)
	require.Equal(t, int64(10), *attrs.Size)
	require.Equal(t, "asd", *attrs.ETag)
	require.Equal(t, "123", attrs.VersionID)
	require.True(t, time.Now().After(*attrs.LastModified))

	msAPI.AssertExpectations(t)
	mbAPI.AssertExpectations(t)
	moAPI.AssertExpectations(t)
	mcAPI.AssertExpectations(t)

	mcAPI.AssertNumberOfCalls(t, "Run", 4)
	mcAPI.AssertNumberOfCalls(t, "SetLock", 1)
}

func TestClientAbortMultipartUpload(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		miAPI = &mockObjectIteratorAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Objects", mock.Anything, mock.MatchedBy(
		func(query *storage.Query) bool { return query.Prefix == "key-mpu-id" },
	)).Return(miAPI)

	call := miAPI.On("Next").Return(&storage.ObjectAttrs{
		Name:    "/path/to/key-mpu-id-f2be662e-458f-4e26-b2d7-74e7cf78edc7",
		Size:    64,
		Updated: (time.Time{}).Add(24 * time.Hour),
	}, nil)

	call.Repeatability = 1

	miAPI.On("Next").Return(nil, iterator.Done)

	mbAPI.On("Object", mock.Anything).Return(moAPI)

	moAPI.On("Retryer", mock.MatchedBy(func(option storage.RetryOption) bool {
		return reflect.DeepEqual(option, storage.WithPolicy(storage.RetryAlways))
	})).Return(moAPI)

	moAPI.On("Delete", mock.Anything).Return(nil)

	client := &Client{serviceAPI: msAPI}

	err := client.AbortMultipartUpload(context.Background(), objcli.AbortMultipartUploadOptions{
		Bucket:   "bucket",
		UploadID: "id",
		Key:      "key",
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 2)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Retryer", 1)
	moAPI.AssertNumberOfCalls(t, "Delete", 1)
}

func TestClientGetBucketLockingStatus(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	output := &storage.BucketAttrs{
		ObjectRetentionMode: "Enabled",
	}

	mbAPI.On("Attrs", mock.Anything).Return(output, nil)

	client := &Client{serviceAPI: msAPI}

	res, err := client.GetBucketLockingStatus(context.Background(), objcli.GetBucketLockingStatusOptions{
		Bucket: "bucket",
	})
	require.NoError(t, err)

	expected := &objval.BucketLockingStatus{
		Enabled: true,
	}

	require.Equal(t, expected, res)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Attrs", 1)
}

func TestClientSetObjectLock(t *testing.T) {
	var (
		msAPI = &mockServiceAPI{}
		mbAPI = &mockBucketAPI{}
		moAPI = &mockObjectAPI{}
	)

	msAPI.On("Bucket", mock.MatchedBy(func(bucket string) bool { return bucket == "bucket" })).Return(mbAPI)

	mbAPI.On("Object", mock.MatchedBy(func(key string) bool { return key == "key" })).Return(moAPI)

	moAPI.On("Generation", mock.MatchedBy(func(gen int64) bool { return gen == 1234 })).Return(moAPI)

	now := time.Now()
	expirationTime := now.AddDate(0, 0, 5)

	moAPI.On("Update", mock.Anything, mock.MatchedBy(
		func(attrs storage.ObjectAttrsToUpdate) bool {
			if attrs.Retention == nil {
				return false
			}

			modeMatch := attrs.Retention.Mode == "Locked"
			periodMatch := attrs.Retention.RetainUntil.Equal(expirationTime)

			return modeMatch && periodMatch
		},
	)).Return(nil, nil)

	client := &Client{serviceAPI: msAPI}

	err := client.SetObjectLock(context.Background(), objcli.SetObjectLockOptions{
		Bucket:    "bucket",
		Key:       "key",
		VersionID: "1234",
		Lock:      objcli.NewComplianceLock(expirationTime),
	})
	require.NoError(t, err)

	msAPI.AssertExpectations(t)
	msAPI.AssertNumberOfCalls(t, "Bucket", 1)

	mbAPI.AssertExpectations(t)
	mbAPI.AssertNumberOfCalls(t, "Object", 1)

	moAPI.AssertExpectations(t)
	moAPI.AssertNumberOfCalls(t, "Generation", 1)
	moAPI.AssertNumberOfCalls(t, "Update", 1)
}
