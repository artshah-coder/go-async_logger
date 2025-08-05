package main

import (
	context "context"
	"encoding/json"
	"log"
	"net"
	"regexp"
	"sync"
	"time"

	"google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

type BizSrv struct {
	UnimplementedBizServer
	adminSrv *AdminSrv
}

func match(slice []string, str string) (bool, error) {
	for _, s := range slice {
		re, err := regexp.Compile(s)
		if err != nil {
			return false, err
		}
		if re.MatchString(str) {
			return true, nil
		}
	}
	return false, nil
}

func NewBizSrv(adminSrv *AdminSrv) *BizSrv {
	return &BizSrv{adminSrv: adminSrv}
}

func (biz *BizSrv) checkACL(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	consumer := md.Get("consumer")
	method := md.Get("method")
	if len(consumer) == 0 || len(method) == 0 {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	templates, ok := biz.adminSrv.ACL[consumer[0]]
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	ok, err := match(templates, method[0])
	if err != nil {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}
	return nil
}

func (biz *BizSrv) Check(ctx context.Context, dummy *Nothing) (*Nothing, error) {
	if err := biz.checkACL(ctx); err != nil {
		return nil, err
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	consumer := md.Get("consumer")
	method := md.Get("method")
	authority := md.Get(":authority")
	if len(consumer) == 0 || len(method) == 0 || len(authority) == 0 {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}

	biz.adminSrv.L.Publish(&Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer[0],
		Method:    method[0],
		Host:      authority[0] + method[0],
	})

	return &Nothing{}, nil
}

func (biz *BizSrv) Add(ctx context.Context, dummy *Nothing) (*Nothing, error) {
	if err := biz.checkACL(ctx); err != nil {
		return nil, err
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	consumer := md.Get("consumer")
	method := md.Get("method")
	authority := md.Get(":authority")
	if len(consumer) == 0 || len(method) == 0 || len(authority) == 0 {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}

	biz.adminSrv.L.Publish(&Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer[0],
		Method:    method[0],
		Host:      authority[0] + method[0],
	})

	return &Nothing{}, nil
}

func (biz *BizSrv) Test(ctx context.Context, dummy *Nothing) (*Nothing, error) {
	if err := biz.checkACL(ctx); err != nil {
		return nil, err
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	consumer := md.Get("consumer")
	method := md.Get("method")
	authority := md.Get(":authority")
	if len(consumer) == 0 || len(method) == 0 || len(authority) == 0 {
		return nil, grpc.Errorf(codes.Internal, codes.Internal.String())
	}

	biz.adminSrv.L.Publish(&Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer[0],
		Method:    method[0],
		Host:      authority[0] + method[0],
	})

	return &Nothing{}, nil
}

type AdminSrv struct {
	UnimplementedAdminServer
	ACL map[string][]string
	L   *Logs
	S   *Stats
}

type Stats struct {
	mu     sync.Mutex
	subs   map[string]chan *Stat
	quit   chan struct{}
	closed bool
}

type Logs struct {
	mu     sync.Mutex
	subs   map[string]chan *Event
	quit   chan struct{}
	closed bool
}

func NewLogs() *Logs {
	return &Logs{
		subs: make(map[string]chan *Event),
		quit: make(chan struct{}),
	}
}

func (l *Logs) Publish(log *Event) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return
	}

	for _, ch := range l.subs {
		ch <- log
	}
}

func (l *Logs) Subscribe(consumer string) <-chan *Event {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return nil
	}

	ch := make(chan *Event)
	l.subs[consumer] = ch
	return ch
}

func (l *Logs) Close(consumer string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return
	}

	if l.subs[consumer] != nil {
		close(l.subs[consumer])
		delete(l.subs, consumer)
	}

	if len(l.subs) == 0 {
		l.closed = true
		close(l.quit)
	}
}

func NewStats() *Stats {
	return &Stats{
		subs: make(map[string]chan *Stat),
		quit: make(chan struct{}),
	}
}

func (s *Stats) Publish(consumer string, stat *Stat) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return
	}

	if ch, ok := s.subs[consumer]; ok {
		ch <- stat
	}
}

func (s *Stats) Subscribe(consumer string) <-chan *Stat {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	ch := make(chan *Stat)
	s.subs[consumer] = ch
	return ch
}

func (s *Stats) Close(consumer string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return
	}

	if s.subs[consumer] != nil {
		close(s.subs[consumer])
		delete(s.subs, consumer)
	}

	if len(s.subs) == 0 {
		s.closed = true
		close(s.quit)
	}
}

type WrappedServerStream struct {
	grpc.ServerStream
	WrappedContext context.Context
}

func (w *WrappedServerStream) Context() context.Context {
	return w.WrappedContext
}

func NewAdminSrv(acl map[string][]string) *AdminSrv {
	return &AdminSrv{
		ACL: acl,
		L:   NewLogs(),
		S:   NewStats(),
	}
}

func WrapServerStream(stream grpc.ServerStream) *WrappedServerStream {
	if existing, ok := stream.(*WrappedServerStream); ok {
		return existing
	}
	return &WrappedServerStream{ServerStream: stream, WrappedContext: stream.Context()}
}

func (adm *AdminSrv) checkACL(stream grpc.ServerStream) error {
	md, ok := metadata.FromIncomingContext(stream.Context())
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	consumer := md.Get("consumer")
	method := md.Get("method")
	if len(consumer) == 0 || len(method) == 0 {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	templates, ok := adm.ACL[consumer[0]]
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	ok, err := match(templates, method[0])
	if err != nil {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	if !ok {
		return grpc.Errorf(codes.Unauthenticated, codes.Unauthenticated.String())
	}

	return nil
}

func (adm *AdminSrv) Logging(dummy *Nothing, out Admin_LoggingServer) error {
	if err := adm.checkACL(out); err != nil {
		return err
	}

	md, ok := metadata.FromIncomingContext(out.Context())
	if !ok {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	consumer := md.Get("consumer")
	method := md.Get("method")
	authority := md.Get(":authority")
	if len(consumer) == 0 || len(method) == 0 || len(authority) == 0 {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}

	adm.L.Publish(&Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer[0],
		Method:    method[0],
		Host:      authority[0] + method[0],
	})

	logs := adm.L.Subscribe(consumer[0])

LOOP:
	for {
		select {
		case <-out.Context().Done():
			adm.L.Close(consumer[0])
			break LOOP
		case evt := <-logs:
			out.Send(evt)
		}
	}

	return out.Context().Err()
}

func cleanStat(s *Stat) {
	for key, _ := range s.ByConsumer {
		delete(s.ByConsumer, key)
	}
	for key, _ := range s.ByMethod {
		delete(s.ByMethod, key)
	}
}

func (adm *AdminSrv) Statistics(interval *StatInterval, out Admin_StatisticsServer) error {
	if err := adm.checkACL(out); err != nil {
		return err
	}

	md, ok := metadata.FromIncomingContext(out.Context())
	if !ok {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}
	consumer := md.Get("consumer")
	method := md.Get("method")
	authority := md.Get(":authority")
	if len(consumer) == 0 || len(method) == 0 || len(authority) == 0 {
		return grpc.Errorf(codes.Internal, codes.Internal.String())
	}

	adm.L.Publish(&Event{
		Timestamp: time.Now().Unix(),
		Consumer:  consumer[0],
		Method:    method[0],
		Host:      authority[0] + method[0],
	})

	logs := adm.L.Subscribe(consumer[0])

	stats := &Stat{
		ByMethod:   make(map[string]uint64),
		ByConsumer: make(map[string]uint64),
	}

	ticker := time.NewTicker(time.Duration(interval.IntervalSeconds) * time.Second)
LOOP:
	for {
		select {
		case <-out.Context().Done():
			adm.L.Close(consumer[0])
			break LOOP
		case evt := <-logs:
			stats.ByMethod[evt.Method]++
			stats.ByConsumer[evt.Consumer]++
		case t := <-ticker.C:
			stats.Timestamp = t.Unix()
			out.Send(stats)
			cleanStat(stats)
		}
	}
	ticker.Stop()
	return out.Context().Err()
}

func ACLUnaryInterceptor(ctx context.Context, req interface{},
	info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (interface{}, error) {

	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		md.Append("method", info.FullMethod)
	} else {
		md = metadata.Pairs("method", info.FullMethod)
	}

	return handler(metadata.NewIncomingContext(ctx, md), req)
}

func ACLStreamInterceptor(
	srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler,
) error {
	md, ok := metadata.FromIncomingContext(ss.Context())
	if ok {
		md.Append("method", info.FullMethod)
	} else {
		md = metadata.Pairs("method", info.FullMethod)
	}
	wSS := WrapServerStream(ss)
	wSS.WrappedContext = metadata.NewIncomingContext(ss.Context(), md)

	return handler(srv, wSS)
}

func StartMyMicroservice(ctx context.Context, listenAddr string, ACLData string) error {
	acl := map[string][]string{}
	err := json.Unmarshal([]byte(ACLData), &acl)
	if err != nil {
		return err
	}

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalln("can't listen port", err)
		return err
	}

	server := grpc.NewServer(
		grpc.UnaryInterceptor(ACLUnaryInterceptor),
		grpc.StreamInterceptor(ACLStreamInterceptor),
	)

	admSrv := NewAdminSrv(acl)

	RegisterAdminServer(server, admSrv)
	RegisterBizServer(server, NewBizSrv(admSrv))

	go server.Serve(lis)

	go func(ctx context.Context) {
		<-ctx.Done()
		server.Stop()
	}(ctx)

	return nil
}
