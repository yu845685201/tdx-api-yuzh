package protocol

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// TypeXdxr 除权除息信息功能号
// pytdx 常量 KMSG_XDXRINFO = 0x000f,请求帧固定头 0c1f187600010b000b000f000100 + market + code
const TypeXdxr = 0x000f

var MXdxr = xdxr{}

// XdxrCategory 除权除息事件分类
const (
	XdxrCategory除权除息 uint8 = 1 //除权除息
	XdxrCategory送配股上市 uint8 = 2 //送配股上市
	XdxrCategory非流通股上市 uint8 = 3 //非流通股上市
	XdxrCategory未知股本变动 uint8 = 4 //未知股本变动
	XdxrCategory股本变化 uint8 = 5 //股本变化
	XdxrCategory增发新股 uint8 = 6 //增发新股
	XdxrCategory股份回购 uint8 = 7 //股份回购
	XdxrCategory增发新股上市 uint8 = 8 //增发新股上市
	XdxrCategory转配股上市 uint8 = 9 //转配股上市
	XdxrCategory可转债上市 uint8 = 10 //可转债上市
	XdxrCategory扩缩股 uint8 = 11 //扩缩股
	XdxrCategory非流通股缩股 uint8 = 12 //非流通股缩股
	XdxrCategory送认购权证 uint8 = 13 //送认购权证
	XdxrCategory送认沽权证 uint8 = 14 //送认沽权证
)

var XdxrCategoryName = map[uint8]string{
	1:  "除权除息",
	2:  "送配股上市",
	3:  "非流通股上市",
	4:  "未知股本变动",
	5:  "股本变化",
	6:  "增发新股",
	7:  "股份回购",
	8:  "增发新股上市",
	9:  "转配股上市",
	10: "可转债上市",
	11: "扩缩股",
	12: "非流通股缩股",
	13: "送认购权证",
	14: "送认沽权证",
}

// XdxrEvent 除权除息事件
type XdxrEvent struct {
	Exchange Exchange  //响应回显市场
	Code     string    //响应回显6位代码(全0字节时为空串)
	Date     time.Time //事件日期(除权除息日)
	Category uint8     //事件类别,1=除权除息

	//category=1 除权除息
	Fenhong     float32 //分红,每10股派息
	Peigujia    float32 //配股价
	Songzhuangu float32 //送转股,每10股送转
	Peigu       float32 //配股,每10股配股

	//category=11/12 扩缩股/非流通股缩股
	Suogu float32 //缩股比例

	//category=13/14 送认购权证/送认沽权证
	Xingquanjia float32 //行权价
	Fenshu      float32 //份数

	//category=2-10 股本变动类(经 getVolume 解码)
	Panqianliutong float64 //盘前流通盘
	Panhouliutong  float64 //盘后流通盘
	Qianzongguben  float64 //前总股本
	Houzongguben   float64 //后总股本
}

func (this *XdxrEvent) CategoryName() string {
	if name, ok := XdxrCategoryName[this.Category]; ok {
		return name
	}
	return fmt.Sprintf("%d", this.Category)
}

func (this *XdxrEvent) String() string {
	return fmt.Sprintf("%s %s fenhong=%v peigujia=%v songzhuangu=%v peigu=%v",
		this.Date.Format("2006-01-02"), this.CategoryName(),
		this.Fenhong, this.Peigujia, this.Songzhuangu, this.Peigu)
}

// XdxrResp 除权除息信息响应
type XdxrResp struct {
	Count         uint16
	List          []*XdxrEvent
	DeclaredCount uint16 `json:"-"` //响应头声明条数(截断校验用)
	Truncated     bool   `json:"-"` //短包/截断/日期异常标记(缓存严校验用)
}

func xdxrDayKey(t time.Time) int {
	y, m, d := t.Date()
	return y*10000 + int(m)*100 + d
}

// ExDividendSince 返回 since 之后、且事件日不晚于 today 的除权除息(category=1)事件
// 公告在前、除权在后的"未来事件"不应提前失效缓存,故以 today 为上限
func (this *XdxrResp) ExDividendSince(since, today time.Time) []*XdxrEvent {
	ls := []*XdxrEvent(nil)
	if this == nil {
		return ls
	}
	sinceDay := xdxrDayKey(since)
	todayDay := xdxrDayKey(today)
	for _, v := range this.List {
		if v.Category != XdxrCategory除权除息 {
			continue
		}
		d := xdxrDayKey(v.Date)
		if d > sinceDay && d <= todayDay {
			ls = append(ls, v)
		}
	}
	return ls
}

// PriceAffectingEventsSince 返回 since 之后且不晚于 today 的可能影响复权价格的事件
// 包含: category=1(除权除息)、11(扩缩股)、12(非流通股缩股)及未识别类别(保守失效)
func (this *XdxrResp) PriceAffectingEventsSince(since, today time.Time) []*XdxrEvent {
	ls := []*XdxrEvent(nil)
	if this == nil {
		return ls
	}
	sinceDay := xdxrDayKey(since)
	todayDay := xdxrDayKey(today)
	for _, v := range this.List {
		affectPrice := v.Category == XdxrCategory除权除息 ||
			v.Category == XdxrCategory扩缩股 ||
			v.Category == XdxrCategory非流通股缩股 ||
			v.Category == 0 || v.Category > XdxrCategory送认沽权证
		if !affectPrice {
			continue
		}
		d := xdxrDayKey(v.Date)
		if d > sinceDay && d <= todayDay {
			ls = append(ls, v)
		}
	}
	return ls
}

// HasEchoMismatch 校验响应回显的市场与6位代码是否与请求一致(忽略未回显/全0代码)
func (this *XdxrResp) HasEchoMismatch(exchange Exchange, number string) bool {
	if this == nil {
		return false
	}
	for _, v := range this.List {
		if v == nil || v.Code == "" {
			continue
		}
		if v.Exchange != exchange || v.Code != number {
			return true
		}
	}
	return false
}

func isSixDigits(s string) bool {
	if len(s) != 6 {
		return false
	}
	for i := 0; i < 6; i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ParseXdxrCode 解析证券代码为(市场, 6位数字):
// 支持 6 位(000001)、8 位带市场(SH600519/sz000001/BJ920751)及带点形式(sh.600519)。
// 显式市场原样保留(SH000001 与 SZ000001 严格区分)。
func ParseXdxrCode(code string) (Exchange, string, error) {
	s := strings.TrimSpace(code)
	if len(s) == 9 && s[2] == '.' {
		s = s[:2] + s[3:]
	}
	exchange, number, err := DecodeCode(s)
	if err != nil {
		return 0, "", err
	}
	if !isSixDigits(number) {
		return 0, "", fmt.Errorf("股票代码必须为6位数字: %s", code)
	}
	return exchange, number, nil
}

type xdxr struct{}

/*
Frame 除权除息请求帧(保留既有 6 位入参契约)

对照 pytdx 固定头 0c1f187600010b000b000f000100:
Prefix: 0c
MsgID: 1f187600
Control: 01
Length: 0b00(11=数据域9+2)
Type: 0f00(0x000f)
Data: 0100 + market + code
*/
func (x xdxr) Frame(code string) (*Frame, error) {
	if len(code) != 6 {
		return nil, errors.New("股票代码长度错误")
	}
	exchange, number, err := DecodeCode(code)
	if err != nil {
		return nil, err
	}
	return x.FrameExchange(exchange, number)
}

// FrameCode 支持 6 位或带市场前缀(如 SH600519/SZ000001/BJ920751/sh.600519)的构帧入口
func (x xdxr) FrameCode(code string) (*Frame, error) {
	exchange, number, err := ParseXdxrCode(code)
	if err != nil {
		return nil, err
	}
	return x.FrameExchange(exchange, number)
}

// FrameExchange 按已解析市场与 6 位数字构帧(显式市场字节原样写入)
func (xdxr) FrameExchange(exchange Exchange, number string) (*Frame, error) {
	if exchange != ExchangeSZ && exchange != ExchangeSH && exchange != ExchangeBJ {
		return nil, fmt.Errorf("无效市场类型: %d", exchange)
	}
	if !isSixDigits(number) {
		return nil, errors.New("股票代码长度错误")
	}
	data := []byte{0x01, 0x00}
	data = append(data, exchange.Uint8())
	data = append(data, []byte(number)...)
	return &Frame{
		Control: Control01,
		Type:    TypeXdxr,
		Data:    data,
	}, nil
}

/*
Decode 除权除息响应解析

跳过9字节 -> uint16 记录数
每条记录29字节: market+code(7) + 跳过1 + 日期(4,uint32 YYYYMMDD) + category(1) + 负载(16)
*/
func (xdxr) Decode(bs []byte) (*XdxrResp, error) {
	if len(bs) < 11 {
		//pytdx 在长度不足时返回空列表; 标记 Truncated 供缓存层识别短包
		return &XdxrResp{Truncated: true}, nil
	}
	pos := 9
	declared := Uint16(bs[pos : pos+2])
	resp := &XdxrResp{
		Count:         declared,
		DeclaredCount: declared,
	}
	pos += 2
	if len(bs) < pos+int(declared)*29 {
		resp.Truncated = true
	}

	for i := 0; i < int(declared); i++ {
		if pos+29 > len(bs) {
			resp.Truncated = true
			break
		}
		echoExchange := Exchange(bs[pos])
		echoCode := strings.TrimRight(string(bs[pos+1:pos+7]), "\x00")
		pos += 7 //market(1) + code(6)
		pos += 1 //未知字节

		zipday := Uint32(bs[pos : pos+4])
		year := int(zipday / 10000)
		month := int((zipday % 10000) / 100)
		day := int(zipday % 100)
		pos += 4

		dt := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.Local)
		if year < 1990 || year > 2100 || month < 1 || month > 12 || day < 1 || day > 31 ||
			dt.Year() != year || int(dt.Month()) != month || dt.Day() != day {
			resp.Truncated = true
		}

		event := &XdxrEvent{
			Exchange: echoExchange,
			Code:     echoCode,
			Date:     dt,
			Category: bs[pos],
		}
		pos += 1

		payload := bs[pos : pos+16]
		pos += 16

		switch event.Category {
		case XdxrCategory除权除息:
			//<ffff
			event.Fenhong = getFloat32(payload[0:4])
			event.Peigujia = getFloat32(payload[4:8])
			event.Songzhuangu = getFloat32(payload[8:12])
			event.Peigu = getFloat32(payload[12:16])
		case XdxrCategory扩缩股, XdxrCategory非流通股缩股:
			//<IIfI
			event.Suogu = getFloat32(payload[8:12])
		case XdxrCategory送认购权证, XdxrCategory送认沽权证:
			//<fIfI
			event.Xingquanjia = getFloat32(payload[0:4])
			event.Fenshu = getFloat32(payload[8:12])
		default:
			//<IIII,经 getVolume 解码
			event.Panqianliutong = getVolumeOrZero(payload[0:4])
			event.Qianzongguben = getVolumeOrZero(payload[4:8])
			event.Panhouliutong = getVolumeOrZero(payload[8:12])
			event.Houzongguben = getVolumeOrZero(payload[12:16])
		}

		resp.List = append(resp.List, event)
	}
	resp.Count = uint16(len(resp.List))
	return resp, nil
}

func getFloat32(bs []byte) float32 {
	return math.Float32frombits(Uint32(bs))
}

// getVolumeOrZero 与 pytdx _get_v 保持一致:原始值0时返回0
func getVolumeOrZero(bs []byte) float64 {
	v := Uint32(bs)
	if v == 0 {
		return 0
	}
	return getVolume(v)
}
