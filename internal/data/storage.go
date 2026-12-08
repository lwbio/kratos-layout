package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/pkg/grpcclient"
	storagev1 "github.com/go-kratos/kratos-layout/pkg/storage/v1"
	streamio "github.com/go-kratos/kratos-layout/pkg/stream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const storageChunkSize = 256 * 1024

// storage owns an outbound connection independently of Data. Wire closes it.
type storage struct {
	conn                     *grpc.ClientConn
	client                   storagev1.StorageServiceClient
	parent                   string
	timeout, transferTimeout time.Duration
}

// NewStorage returns a disabled adapter when addr is empty. It does not contact
// the remote service during construction. TLS uses the system trust store.
func NewStorage(c *conf.Service) (biz.Storager, func(), error) {
	cfg := c.GetStorage()
	s := &storage{}
	if strings.TrimSpace(cfg.GetAddr()) == "" {
		return s, func() {}, nil
	}
	var err error
	if s.timeout, err = grpcclient.Timeout(cfg.GetTimeout(), 5*time.Second); err != nil {
		return nil, nil, fmt.Errorf("storage timeout: %w", err)
	}
	if s.transferTimeout, err = grpcclient.Timeout(cfg.GetTransferTimeout(), 10*time.Minute); err != nil {
		return nil, nil, fmt.Errorf("storage transfer timeout: %w", err)
	}
	s.parent = cfg.GetParent()
	if s.parent == "" {
		s.parent = "projects/default"
	}
	conn, cleanup, err := grpcclient.New(grpcclient.Config{Addr: cfg.GetAddr(), Insecure: cfg.GetInsecure()},
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(storageChunkSize+1024)))
	if err != nil {
		return nil, nil, fmt.Errorf("storage client: %w", err)
	}
	s.conn = conn
	s.client = storagev1.NewStorageServiceClient(conn)
	return s, cleanup, nil
}

func (s *storage) Upload(ctx context.Context, filename string, src io.Reader) (string, error) {
	if s.client == nil {
		return "", biz.ErrStorageUnavailable
	}
	if filename == "" || src == nil {
		return "", biz.ErrStorageInvalidArgument
	}
	ctx, cancel := context.WithTimeout(ctx, s.transferTimeout)
	defer cancel()
	stream, err := s.client.CreateObject(ctx)
	if err != nil {
		return "", storageRPCError(ctx, err)
	}
	if err := stream.Send(&storagev1.CreateObjectRequest{Payload: &storagev1.CreateObjectRequest_Metadata{Metadata: &storagev1.UploadMetadata{Parent: s.parent, Filename: filename}}}); err != nil {
		return "", uploadSendError(ctx, stream, err)
	}
	if err := streamio.SendChunks(ctx, src, storageChunkSize, func(chunk []byte) error {
		err := stream.Send(&storagev1.CreateObjectRequest{Payload: &storagev1.CreateObjectRequest_Content{Content: chunk}})
		if err != nil {
			return uploadSendError(ctx, stream, err)
		}
		return nil
	}); err != nil {
		return "", err
	}
	object, err := stream.CloseAndRecv()
	if err != nil {
		return "", storageRPCError(ctx, err)
	}
	if object.GetName() == "" {
		return "", biz.ErrStorageFailure
	}
	return object.Name, nil
}

// Send may report EOF when the server has already sent an error status.
func uploadSendError(ctx context.Context, stream storagev1.StorageService_CreateObjectClient, err error) error {
	if errors.Is(err, io.EOF) {
		_, statusErr := stream.CloseAndRecv()
		if statusErr != nil {
			return storageRPCError(ctx, statusErr)
		}
		return biz.ErrStorageFailure // Premature server success is not a complete upload.
	}
	return storageRPCError(ctx, err)
}

func (s *storage) Download(ctx context.Context, name string) (io.ReadCloser, error) {
	if s.client == nil {
		return nil, biz.ErrStorageUnavailable
	}
	if name == "" {
		return nil, biz.ErrStorageInvalidArgument
	}
	ctx, cancel := context.WithTimeout(ctx, s.transferTimeout)
	stream, err := s.client.GetObject(ctx, &storagev1.GetObjectRequest{Name: name})
	if err != nil {
		mapped := storageRPCError(ctx, err)
		cancel()
		return nil, mapped
	}
	return streamio.NewReader(ctx, cancel, func() ([]byte, error) {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		if err != nil {
			return nil, storageRPCError(ctx, err)
		}
		if len(response.GetContent()) > storageChunkSize {
			return nil, biz.ErrStorageFailure
		}
		return response.GetContent(), nil
	})
}

func (s *storage) GenLink(ctx context.Context, name string) (string, error) {
	if s.client == nil {
		return "", biz.ErrStorageUnavailable
	}
	if name == "" {
		return "", biz.ErrStorageInvalidArgument
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	reply, err := s.client.GetObjectUrl(ctx, &storagev1.GetObjectUrlRequest{Name: name})
	if err != nil {
		return "", storageRPCError(ctx, err)
	}
	if reply.GetUri() == "" {
		return "", biz.ErrStorageFailure
	}
	return reply.Uri, nil
}

func storageRPCError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch status.Code(err) {
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.NotFound:
		return biz.ErrStorageNotFound
	case codes.InvalidArgument, codes.OutOfRange:
		return biz.ErrStorageInvalidArgument
	case codes.Unauthenticated:
		return biz.ErrStorageUnauthenticated
	case codes.PermissionDenied:
		return biz.ErrStoragePermissionDenied
	case codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
		return biz.ErrStorageConflict
	case codes.Unavailable, codes.ResourceExhausted:
		return biz.ErrStorageUnavailable
	default:
		return biz.ErrStorageFailure
	}
}
