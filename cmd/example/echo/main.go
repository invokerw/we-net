// Command echo 在同一个进程中启动服务端和客户端，校验一次往返回显。
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/invokerw/we-net/client"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

const echoMsgID uint16 = 1

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	endpoint := flag.String("endpoint", "tcp://127.0.0.1:0", "监听端点，端口 0 自动分配")
	message := flag.String("message", "hello, we-net", "要回显的内容")
	auth := flag.Bool("auth", false, "启用示例认证")
	compress := flag.Bool("compress", false, "允许 LZ4 压缩")
	encrypt := flag.Bool("encrypt", false, "使用临时身份密钥加密链路")
	flag.Parse()
	u, err := transport.ParseEndpoint(*endpoint)
	if err != nil {
		return err
	}
	serverOpts := []server.Option{server.WithCompression(*compress)}
	var clientOpts []client.Option
	if *auth {
		// 只用于本地演示。实际认证器应在 ctx 限定的时间内验证登录凭据。
		serverOpts = append(serverOpts, server.WithAuthenticator("demo", func(_ context.Context, req *pb.SessionAuth) (*server.AuthResult, error) {
			if string(req.Payload) != "demo-ticket" {
				return nil, session.AuthDenied
			}
			return &server.AuthResult{UserID: "player-1"}, nil
		}))
		clientOpts = append(clientOpts, client.WithAuth(&pb.SessionAuth{Method: "demo", Payload: []byte("demo-ticket")}))
	}
	if *encrypt {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		serverOpts = append(serverOpts, server.WithServerKey(private))
		clientOpts = append(clientOpts, client.WithServerPublicKey(public))
	}
	serverOpts = append(serverOpts, server.WithCallbacks(server.ServerCallbacks{
		OnMessage: func(s session.Session, msgID uint16, payload []byte) {
			if err := s.Send(msgID, payload); err != nil {
				log.Printf("echo: %v", err)
			}
		},
	}))
	srv, err := server.New([]string{*endpoint}, serverOpts...)
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}
	// 回显超时时也要给关闭流程独立的等待时间。
	shutdown := func(stop func(context.Context) error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = errors.Join(err, stop(ctx))
	}
	defer shutdown(srv.Shutdown)
	u.Host = srv.ListenAddrs()[0]
	replies := make(chan []byte, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	clientOpts = append(clientOpts, client.WithCallbacks(client.ClientCallbacks{
		OnMessage: func(_ session.Session, msgID uint16, payload []byte) {
			if msgID != echoMsgID {
				return
			}
			select {
			case replies <- payload:
			case <-ctx.Done():
			}
		},
	}))
	c, err := client.New(u.String(), clientOpts...)
	if err != nil {
		return err
	}
	defer shutdown(c.Close)
	s, err := c.Connect(ctx)
	if err != nil {
		return err
	}
	if err := s.Send(echoMsgID, []byte(*message)); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case reply := <-replies:
		if !bytes.Equal(reply, []byte(*message)) {
			return errors.New("unexpected echo")
		}
		fmt.Println(string(reply))
		return nil
	}
}
