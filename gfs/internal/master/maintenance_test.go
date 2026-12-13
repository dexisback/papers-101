package master

import (
	"testing"

	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func TestHiddenOriginal(t *testing.T) {
	if got, ok := hiddenOriginal("/.deleted/1234/logs/a"); !ok || got != "/logs/a" {
		t.Fatalf("hiddenOriginal = %q %v", got, ok)
	}
	if _, ok := hiddenOriginal("/logs/a"); ok {
		t.Fatal("a normal path has no original name")
	}
}

func TestUndeleteRules(t *testing.T) {
	m := startMaster(t)
	call := func(method string, req, resp any) error { return rpc.Call(m.Addr(), method, req, resp) }
	call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	call(rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/f"}, nil)
	var hidden rpc.ListFilesResp
	call(rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: hiddenPrefix}, &hidden)

	// Someone creates /f again: undeleting the old one must not overwrite it.
	call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	if err := call(rpc.MethodUndelete, &rpc.UndeleteReq{Path: hidden.Paths[0]}, nil); err == nil {
		t.Fatal("undelete over an existing file must fail")
	}
	call(rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/f"}, nil)
	if err := call(rpc.MethodUndelete, &rpc.UndeleteReq{Path: hidden.Paths[0]}, nil); err != nil {
		t.Fatal(err)
	}
	if err := call(rpc.MethodUndelete, &rpc.UndeleteReq{Path: "/f"}, nil); err == nil {
		t.Fatal("undelete of a normal path must fail")
	}
}
