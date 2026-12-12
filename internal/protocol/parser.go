package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"sync"
	"unsafe"
)

// RESP 协议类型
const (
	SimpleString = '+' // 简单字符串
	Error        = '-' // 错误
	Integer      = ':' // 整数
	BulkString   = '$' // 批量字符串
	Array        = '*' // 数组
)

// Request Redis 请求
type Request struct {
	Cmd    string
	Args   [][]byte
	cmdBuf []byte
}

// Response Redis 响应
type Response struct {
	Type   byte
	Value  interface{}
	Error  error
	pooled bool
}

// Parser RESP 协议解析器
type Parser struct {
	reader *bufio.Reader
	limits ParseLimits
}

var requestPool = sync.Pool{
	New: func() interface{} {
		return &Request{Args: make([][]byte, 0, 8), cmdBuf: make([]byte, 0, 16)}
	},
}

var responsePool = sync.Pool{
	New: func() interface{} {
		return &Response{}
	},
}

// ParseLimits caps request lengths. Nonpositive limits are disabled.
type ParseLimits struct {
	MaxBulkLen  int
	MaxArrayLen int
}

func acquireResponse() *Response {
	r := responsePool.Get().(*Response)
	r.Type = 0
	r.Value = nil
	r.Error = nil
	r.pooled = true
	return r
}

func ReleaseResponse(resp *Response) {
	if resp == nil || !resp.pooled {
		return
	}
	resp.Type = 0
	resp.Value = nil
	resp.Error = nil
	resp.pooled = false
	responsePool.Put(resp)
}

func acquireRequest() *Request {
	req := requestPool.Get().(*Request)
	req.Cmd = ""
	req.Args = req.Args[:0]
	req.cmdBuf = req.cmdBuf[:0]
	return req
}

func ReleaseRequest(req *Request) {
	if req == nil {
		return
	}
	req.Cmd = ""
	for i := range req.cmdBuf {
		req.cmdBuf[i] = 0
	}
	req.cmdBuf = req.cmdBuf[:0]
	for i := range req.Args {
		req.Args[i] = nil
	}
	req.Args = req.Args[:0]
	requestPool.Put(req)
}

// NewParser 创建解析器
func NewParser(conn io.Reader) *Parser {
	return (ParseLimits{}).NewParser(conn)
}

func (limits ParseLimits) NewParser(conn io.Reader) *Parser {
	return &Parser{reader: bufio.NewReader(conn), limits: limits}
}

var (
	errInvalidInt         = errors.New("invalid int")
	errInvalidArrayLength = errors.New("invalid array length")
	errInvalidBulkLength  = errors.New("invalid bulk string length")
	errEmptyArray         = errors.New("empty array")
)

func parseIntBytes(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, errInvalidInt
	}
	negative := b[0] == '-'
	limit := uint(math.MaxInt)
	if negative {
		b = b[1:]
		if len(b) == 0 {
			return 0, errInvalidInt
		}
		limit++
	}

	cutoff, lastDigit := limit/10, limit%10
	var n uint
	for _, c := range b {
		digit := uint(c - '0')
		if digit > 9 || n > cutoff || (n == cutoff && digit > lastDigit) {
			return 0, errInvalidInt
		}
		n = n*10 + digit
	}
	if negative {
		// Convert after subtracting, including when the magnitude is MaxInt+1.
		return int(0 - n), nil
	}
	return int(n), nil
}

func (limits ParseLimits) arrayLength(count int, err error) (int, error) {
	if err != nil || count < 0 || (limits.MaxArrayLen > 0 && count > limits.MaxArrayLen) {
		return 0, errInvalidArrayLength
	}
	if count == 0 {
		return 0, errEmptyArray
	}
	return count, nil
}

func (limits ParseLimits) bulkLength(length int, err error) (int, error) {
	if err != nil || length < -1 || length > math.MaxInt-2 || (limits.MaxBulkLen > 0 && length > limits.MaxBulkLen) {
		return 0, errInvalidBulkLength
	}
	return length, nil
}

func setCmdUpperFromBytes(req *Request, src []byte) {
	n := len(src)
	if cap(req.cmdBuf) < n {
		req.cmdBuf = make([]byte, n)
	} else {
		req.cmdBuf = req.cmdBuf[:n]
	}
	for i := 0; i < n; i++ {
		c := src[i]
		if c >= 'a' && c <= 'z' {
			c = c - ('a' - 'A')
		}
		req.cmdBuf[i] = c
	}
	req.Cmd = unsafe.String(unsafe.SliceData(req.cmdBuf), n)
}

// ParseRequest 解析请求
func (p *Parser) ParseRequest() (*Request, error) {
	line, err := p.readLine()
	if err != nil {
		return nil, err
	}

	if len(line) == 0 {
		return nil, fmt.Errorf("empty request")
	}

	// 检查是否是数组类型
	if line[0] != Array {
		return nil, fmt.Errorf("invalid protocol: expected array")
	}

	count, err := p.limits.arrayLength(parseIntBytes(line[1:]))
	if err != nil {
		return nil, err
	}
	if count-1 > math.MaxInt/int(unsafe.Sizeof([]byte(nil))) {
		return nil, errInvalidArrayLength
	}

	// 第一个元素是命令
	cmd, err := p.readBulkString()
	if err != nil {
		return nil, err
	}

	// 解析参数
	req := acquireRequest()
	if capacity := min(count-1, p.reader.Buffered()/4); cap(req.Args) < capacity {
		req.Args = make([][]byte, 0, capacity)
	}
	for i := 1; i < count; i++ {
		arg, err := p.readBulkString()
		if err != nil {
			ReleaseRequest(req)
			return nil, err
		}
		req.Args = append(req.Args, arg)
	}

	setCmdUpperFromBytes(req, cmd)
	return req, nil
}

// readLine 读取一行
func (p *Parser) readLine() ([]byte, error) {
	line, err := p.reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}

	// 移除 \r\n
	if len(line) >= 2 && line[len(line)-2] == '\r' {
		line = line[:len(line)-2]
	} else if len(line) >= 1 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}

	return line, nil
}

// readBulkString 读取批量字符串
func (p *Parser) readBulkString() ([]byte, error) {
	line, err := p.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != BulkString {
		return nil, fmt.Errorf("expected bulk string")
	}
	length, err := p.limits.bulkLength(parseIntBytes(line[1:]))
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return []byte{}, nil
	}

	// A header alone must not reserve an arbitrarily large payload.
	var buf []byte
	if length+2 <= p.reader.Size() {
		buf = make([]byte, length+2)
		_, err = io.ReadFull(p.reader, buf)
	} else {
		buf, err = io.ReadAll(io.LimitReader(p.reader, int64(length)+2))
		if err == nil && len(buf) < length+2 {
			err = io.ErrUnexpectedEOF
			if len(buf) == 0 {
				err = io.EOF
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return buf[:length:length], nil
}

// ParseOneRequest 从字节切片中解析一个请求
// 返回：request, consumed bytes, error
// 如果数据不足以构成一个完整请求，返回 nil, 0, nil
func ParseOneRequest(data []byte) (*Request, int, error) {
	return (ParseLimits{}).ParseOneRequest(data)
}

func (limits ParseLimits) ParseOneRequest(data []byte) (*Request, int, error) {
	req, consumed, err := limits.parseOneRequest(data, true)
	if req != nil {
		for i, arg := range req.Args {
			req.Args[i] = append([]byte(nil), arg...)
		}
	}
	return req, consumed, err
}

func ParseOneRequestFast(data []byte) (*Request, int, error) {
	return (ParseLimits{}).ParseOneRequestFast(data)
}

func (limits ParseLimits) ParseOneRequestFast(data []byte) (*Request, int, error) {
	return limits.parseOneRequest(data, false)
}

// requestLength consumes a length header including its already checked marker.
// Width zero indicates an incomplete header. Both paths apply the same limits.
func requestLength(data []byte, allowPlus bool) (length, width int, err error) {
	if len(data) >= 4 && data[1]-'0' <= 9 && data[2] == '\r' && data[3] == '\n' {
		return int(data[1] - '0'), 4, nil
	}
	end := bytes.IndexByte(data, '\n')
	if end < 0 {
		return 0, 0, nil
	}
	line := data[1:end]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	// Only the ordinary slice parser historically accepts a leading plus.
	if allowPlus && len(line) > 1 && line[0] == '+' && line[1]-'0' <= 9 {
		line = line[1:]
	}
	length, err = parseIntBytes(line)
	return length, end + 1, err
}

func (limits ParseLimits) parseOneRequest(data []byte, allowLegacy bool) (*Request, int, error) {
	if len(data) == 0 {
		return nil, 0, nil
	}
	if data[0] != Array {
		return nil, 0, fmt.Errorf("invalid protocol: expected array")
	}

	count, offset, err := requestLength(data, allowLegacy)
	if offset == 0 {
		return nil, 0, nil
	}
	if count, err = limits.arrayLength(count, err); err != nil {
		return nil, 0, err
	}
	req := acquireRequest()
	// Every argument requires at least four bytes even with a null body and a
	// bare newline. Avoid reserving space for a declared count before it arrives.
	if capacity := min(count-1, (len(data)-offset)/4); cap(req.Args) < capacity {
		req.Args = make([][]byte, 0, capacity)
	}

	var cmdBytes []byte
	for i := 0; i < count; i++ {
		if offset >= len(data) {
			ReleaseRequest(req)
			return nil, 0, nil
		}
		if data[offset] != BulkString {
			ReleaseRequest(req)
			return nil, 0, fmt.Errorf("expected bulk string")
		}

		length, width, err := requestLength(data[offset:], allowLegacy)
		if width == 0 {
			ReleaseRequest(req)
			return nil, 0, nil
		}
		if length, err = limits.bulkLength(length, err); err != nil {
			ReleaseRequest(req)
			return nil, 0, err
		}
		offset += width
		var arg []byte
		if length >= 0 {
			if length > len(data)-offset-2 {
				ReleaseRequest(req)
				return nil, 0, nil
			}
			arg = data[offset : offset+length]
			offset += length + 2
		}
		if i == 0 {
			cmdBytes = arg
		} else {
			req.Args = append(req.Args, arg)
		}
	}

	if len(cmdBytes) == 0 && !allowLegacy {
		ReleaseRequest(req)
		return nil, 0, fmt.Errorf("empty request")
	}

	setCmdUpperFromBytes(req, cmdBytes)
	return req, offset, nil
}

// EncodeResponse 编码响应
func EncodeResponse(resp *Response) []byte {
	dst := make([]byte, 0, 256)
	return EncodeResponseInto(dst, resp)
}

func EncodeResponseInto(dst []byte, resp *Response) []byte {
	dst = dst[:0]
	appendResponse(&dst, resp)
	return dst
}

func AppendResponse(dst []byte, resp *Response) []byte {
	appendResponse(&dst, resp)
	return dst
}

func appendCRLF(dst *[]byte) {
	*dst = append(*dst, '\r', '\n')
}

func appendInt(dst *[]byte, v int64) {
	*dst = strconv.AppendInt(*dst, v, 10)
}

func appendUint(dst *[]byte, v uint64) {
	*dst = strconv.AppendUint(*dst, v, 10)
}

func appendBulkString(dst *[]byte, s string) {
	var payload []byte
	*dst, payload = ReserveBulk(*dst, len(s))
	copy(payload, s)
}

func appendResponse(dst *[]byte, resp *Response) {
	switch resp.Type {
	case SimpleString:
		*dst = append(*dst, SimpleString)
		*dst = append(*dst, resp.Value.(string)...)
		appendCRLF(dst)
	case Error:
		*dst = append(*dst, Error)
		if resp.Error != nil {
			*dst = append(*dst, resp.Error.Error()...)
		} else if s, ok := resp.Value.(string); ok {
			*dst = append(*dst, s...)
		} else {
			*dst = append(*dst, fmt.Sprintf("%v", resp.Value)...)
		}
		appendCRLF(dst)
	case Integer:
		*dst = append(*dst, Integer)
		switch v := resp.Value.(type) {
		case int64:
			appendInt(dst, v)
		case int:
			appendInt(dst, int64(v))
		case uint64:
			appendUint(dst, v)
		default:
			appendInt(dst, 0)
		}
		appendCRLF(dst)
	case BulkString:
		if resp.Value == nil {
			*dst = AppendNull(*dst)
			return
		}
		switch v := resp.Value.(type) {
		case string:
			appendBulkString(dst, v)
		case []byte:
			*dst = AppendBulkBytes(*dst, v)
		default:
			appendBulkString(dst, fmt.Sprintf("%v", resp.Value))
		}
	case Array:
		*dst = append(*dst, Array)
		if resp.Value == nil {
			*dst = append(*dst, '-', '1')
			appendCRLF(dst)
			return
		}
		switch arr := resp.Value.(type) {
		case []string:
			appendInt(dst, int64(len(arr)))
			appendCRLF(dst)
			for _, item := range arr {
				appendBulkString(dst, item)
			}
		case []*Response:
			appendInt(dst, int64(len(arr)))
			appendCRLF(dst)
			for _, item := range arr {
				if item == nil {
					*dst = append(*dst, BulkString)
					*dst = append(*dst, '-', '1')
					appendCRLF(dst)
					continue
				}
				appendResponse(dst, item)
			}
		default:
			appendInt(dst, 0)
			appendCRLF(dst)
		}
	}
}

// MakeSimpleString 创建简单字符串响应
func MakeSimpleString(value string) *Response {
	resp := acquireResponse()
	resp.Type = SimpleString
	resp.Value = value
	return resp
}

// MakeError 创建错误响应
func MakeError(err error) *Response {
	resp := acquireResponse()
	resp.Type = Error
	resp.Error = err
	return resp
}

// MakeInteger 创建整数响应
func MakeInteger(value int64) *Response {
	resp := acquireResponse()
	resp.Type = Integer
	resp.Value = value
	return resp
}

// MakeBulkString 创建批量字符串响应
func MakeBulkString(value string) *Response {
	resp := acquireResponse()
	resp.Type = BulkString
	resp.Value = value
	return resp
}

// MakeArray 创建数组响应
func MakeArray(items []string) *Response {
	resp := acquireResponse()
	resp.Type = Array
	resp.Value = items
	return resp
}

func MakeArrayResponses(items []*Response) *Response {
	resp := acquireResponse()
	resp.Type = Array
	resp.Value = items
	return resp
}

func MakeNullArray() *Response {
	resp := acquireResponse()
	resp.Type = Array
	resp.Value = nil
	return resp
}

// MakeNull 创建空响应
func MakeNull() *Response {
	resp := acquireResponse()
	resp.Type = BulkString
	resp.Value = nil
	return resp
}
