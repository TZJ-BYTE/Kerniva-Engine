package rustengine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

type kernivaBuf struct {
	Ptr unsafe.Pointer
	Len uintptr
}

type nativeProc struct{ address uintptr }

//go:uintptrescapes
func (p *nativeProc) Call(args ...uintptr) (uintptr, uintptr, error) {
	r1, r2, _ := purego.SyscallN(p.address, args...)
	return r1, r2, nil
}

type dllAPI struct {
	dll     uintptr
	bufFree *nativeProc
}

var (
	loadMu sync.Mutex
	api    *dllAPI
)

func ensureDLL() error {
	loadMu.Lock()
	defer loadMu.Unlock()
	if api != nil {
		return nil
	}
	filename := "libkerniva_engine.so"
	switch runtime.GOOS {
	case "windows":
		filename = "kerniva_engine.dll"
	case "darwin":
		filename = "libkerniva_engine.dylib"
	}
	var candidates []string
	if explicit := os.Getenv("KERNIVA_ENGINE_LIBRARY"); explicit != "" {
		candidates = []string{explicit}
	} else {
		executable, err := os.Executable()
		if err == nil {
			candidates = append(candidates, filepath.Join(filepath.Dir(executable), filename))
		}
		current, err := os.Getwd()
		if err == nil {
			for dir := current; ; dir = filepath.Dir(dir) {
				candidates = append(candidates, filepath.Join(dir, "bin", filename), filepath.Join(dir, "kerniva_engine", "target", "release", filename))
				if filepath.Dir(dir) == dir {
					break
				}
			}
		}
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err != nil {
			continue
		}
		loaded, err := loadDLL(candidate)
		if err != nil {
			return err
		}
		api = loaded
		return nil
	}
	return fmt.Errorf("prebuilt Kerniva Engine library %s not found, run the build script or set KERNIVA_ENGINE_LIBRARY", filename)
}

func loadDLL(path string) (*dllAPI, error) {
	dll, err := openLibrary(path)
	if err != nil {
		return nil, fmt.Errorf("load rust engine dll: %w", err)
	}

	address, err := findSymbol(dll, "kerniva_buf_free")
	if err != nil {
		closeLibrary(dll)
		return nil, fmt.Errorf("find proc kerniva_buf_free: %w", err)
	}
	return &dllAPI{dll: dll, bufFree: &nativeProc{address: address}}, nil
}

func freeBuf(buf kernivaBuf) {
	if buf.Ptr == nil || buf.Len == 0 {
		return
	}
	api.bufFree.Call(uintptr(buf.Ptr), uintptr(buf.Len))
}

func consumeErr(prefix string, buf kernivaBuf) error {
	if buf.Ptr == nil || buf.Len == 0 {
		return errors.New(prefix)
	}
	defer freeBuf(buf)
	msg := string(unsafe.Slice((*byte)(buf.Ptr), int(buf.Len)))
	return fmt.Errorf("%s: %s", prefix, msg)
}
