package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/injoyai/tdx/protocol"
)

func setupQfqTestEnv(t *testing.T, now time.Time) string {
	t.Helper()
	oldDir := qfqDatabaseDir
	oldXdxr := qfqFetchXdxr
	oldRaw := qfqFetchRawDay
	oldSrc := qfqFetchSource
	oldNow := qfqNow

	dir := t.TempDir()
	qfqDatabaseDir = filepath.Join(dir, "database")
	qfqNow = func() time.Time { return now }

	t.Cleanup(func() {
		qfqDatabaseDir = oldDir
		qfqFetchXdxr = oldXdxr
		qfqFetchRawDay = oldRaw
		qfqFetchSource = oldSrc
		qfqNow = oldNow
	})
	return dir
}

func mkBar(dateStr string, o, h, l, c protocol.Price, vol int64, amt protocol.Price) *protocol.Kline {
	tm, _ := time.ParseInLocation("20060102", dateStr, time.Local)
	tm = time.Date(tm.Year(), tm.Month(), tm.Day(), 15, 0, 0, 0, time.Local)
	return &protocol.Kline{
		Open: o, High: h, Low: l, Close: c,
		Volume: vol, Amount: amt, Time: tm,
	}
}

func TestNormalizeQfqCode(t *testing.T) {
	cases := []struct {
		in     string
		want   string
		wantEx protocol.Exchange
	}{
		{"600519", "SH600519", protocol.ExchangeSH},
		{"sh600519", "SH600519", protocol.ExchangeSH},
		{"SH600519", "SH600519", protocol.ExchangeSH},
		{"sh.600519", "SH600519", protocol.ExchangeSH},
		{"000001", "SZ000001", protocol.ExchangeSZ},
		{"sz000001", "SZ000001", protocol.ExchangeSZ},
		{"SH000001", "SH000001", protocol.ExchangeSH},
		{"bj920751", "BJ920751", protocol.ExchangeBJ},
		{"BJ430047", "BJ430047", protocol.ExchangeBJ},
	}
	for _, tc := range cases {
		canon, ex, num, err := normalizeQfqCode(tc.in)
		if err != nil {
			t.Fatalf("normalizeQfqCode(%q) 失败: %v", tc.in, err)
		}
		if canon != tc.want || ex != tc.wantEx || len(num) != 6 {
			t.Fatalf("normalizeQfqCode(%q) = (%s, %v, %s), want (%s, %v)", tc.in, canon, ex, num, tc.want, tc.wantEx)
		}
	}
	if _, _, _, err := normalizeQfqCode("BAD123"); err == nil {
		t.Fatal("非法代码应报错")
	}
}

func TestQfqCacheColdWarmHitAppendAndLast(t *testing.T) {
	// 设当前时间为 2026-11-27 16:00 (已收盘)
	setupQfqTestEnv(t, time.Date(2026, 11, 27, 16, 0, 0, 0, time.Local))

	srcCalls := 0
	xdxrCalls := 0
	rawCalls := 0

	qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
		srcCalls++
		return &protocol.KlineResp{
			Count: 3,
			List: []*protocol.Kline{
				mkBar("20261124", 10000, 10200, 9900, 10100, 1000, 1010000000),
				mkBar("20261125", 10100, 10400, 10050, 10300, 1200, 1236000000),
				mkBar("20261126", 10300, 10600, 10200, 10500, 1500, 1575000000),
			},
		}, nil
	}
	qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
		xdxrCalls++
		if code != "SH600519" {
			t.Fatalf("XDXR 期望规范键 SH600519, 实际 %s", code)
		}
		return &protocol.XdxrResp{Count: 0, DeclaredCount: 0, Truncated: false}, nil
	}
	qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) {
		rawCalls++
		return &protocol.KlineResp{
			Count: 3,
			List: []*protocol.Kline{
				mkBar("20261125", 10100, 10400, 10050, 10300, 1200, 1236000000),
				mkBar("20261126", 10300, 10600, 10200, 10500, 1500, 1575000000),
				mkBar("20261127", 10500, 10900, 10450, 10800, 2000, 2160000000),
			},
		}, nil
	}

	// 1. 冷启动(小写输入 sh600519 -> 规范落盘 SH600519.db)
	resp1, err := getQfqKlineDayCached("sh600519", false, 2)
	if err != nil {
		t.Fatalf("冷启动失败: %v", err)
	}
	if srcCalls != 1 || len(resp1.List) != 2 {
		t.Fatalf("冷启动应回源1次并返回2条: srcCalls=%d len=%d", srcCalls, len(resp1.List))
	}
	if _, err := os.Stat(qfqDBPath("SH600519")); err != nil {
		t.Fatalf("规范缓存文件 SH600519.db 未生成: %v", err)
	}

	// 2. 次日热命中(换用大写 SH600519 -> 命中缓存、不回源 THS、追加 20261127)
	resp2, err := getQfqKlineDayCached("SH600519", false, 2)
	if err != nil {
		t.Fatalf("热命中失败: %v", err)
	}
	if srcCalls != 1 {
		t.Fatalf("热命中不应回源 THS, 实际 srcCalls=%d", srcCalls)
	}
	if xdxrCalls != 1 || rawCalls != 1 {
		t.Fatalf("应调 1 次 XDXR 与 1 次 raw tail: xdxr=%d raw=%d", xdxrCalls, rawCalls)
	}
	if len(resp2.List) != 2 {
		t.Fatalf("tail=2 应返回 2 条, 实际 %d", len(resp2.List))
	}
	// 验证首条(20261126)的 Last 准确等于前一日(20261125)的 Close=10300, 非 0
	if resp2.List[0].Close != 10500 || resp2.List[0].Last != 10300 {
		t.Fatalf("首条 Last 异常: close=%d last=%d", resp2.List[0].Close, resp2.List[0].Last)
	}
	// 验证追加条(20261127)的价格与昨收
	if resp2.List[1].Close != 10800 || resp2.List[1].Last != 10500 || resp2.List[1].Amount != 2160000000 {
		t.Fatalf("追加条数据异常: %+v", resp2.List[1])
	}

	// 3. 当日再次查询(用 6 位代码 600519 -> 依然命中且 0 追加, Last 仍非 0)
	resp3, err := getQfqKlineDayCached("600519", false, 2)
	if err != nil {
		t.Fatalf("二次命中失败: %v", err)
	}
	if srcCalls != 1 || resp3.List[0].Last != 10300 || resp3.List[1].Close != 10800 {
		t.Fatalf("二次命中结果异常: srcCalls=%d list=%+v", srcCalls, resp3.List)
	}
}

func TestQfqCacheInvalidationGuards(t *testing.T) {
	setupQfqTestEnv(t, time.Date(2026, 11, 27, 16, 0, 0, 0, time.Local))

	baseResp := &protocol.KlineResp{
		Count: 2,
		List: []*protocol.Kline{
			mkBar("20261125", 10000, 10200, 9900, 10100, 1000, 1010000000),
			mkBar("20261126", 10100, 10400, 10050, 10300, 1200, 1236000000),
		},
	}

	// 子场景A: 锚定日后出现除权事件 -> 必须回源
	t.Run("xdxr_event_triggers_rebuild", func(t *testing.T) {
		srcCalls := 0
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			srcCalls++
			return baseResp, nil
		}
		_, err := getQfqKlineDayCached("SZ000001", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		exDate, _ := time.ParseInLocation("20060102", "20261127", time.Local)
		qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
			return &protocol.XdxrResp{
				Count: 1, DeclaredCount: 1,
				List: []*protocol.XdxrEvent{{Exchange: protocol.ExchangeSZ, Code: "000001", Date: exDate, Category: protocol.XdxrCategory除权除息}},
			}, nil
		}
		_, err = getQfqKlineDayCached("SZ000001", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		if srcCalls != 2 {
			t.Fatalf("检测到除权事件应回源, 实际 srcCalls=%d", srcCalls)
		}
	})

	// 子场景B: XDXR 响应截断 -> 保守回源
	t.Run("xdxr_truncated_triggers_rebuild", func(t *testing.T) {
		srcCalls := 0
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			srcCalls++
			return baseResp, nil
		}
		_, _ = getQfqKlineDayCached("SZ000002", false, 5)
		qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
			return &protocol.XdxrResp{Truncated: true}, nil
		}
		_, err := getQfqKlineDayCached("SZ000002", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		if srcCalls != 2 {
			t.Fatalf("XDXR 截断应保守回源, 实际 srcCalls=%d", srcCalls)
		}
	})

	// 子场景C: 锚定日收盘价接缝偏差超限(>10厘) -> 拒绝追加并回源
	t.Run("seam_price_mismatch_triggers_rebuild", func(t *testing.T) {
		srcCalls := 0
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			srcCalls++
			return baseResp, nil
		}
		_, _ = getQfqKlineDayCached("SH600036", false, 5)
		qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
			return &protocol.XdxrResp{}, nil
		}
		qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) {
			return &protocol.KlineResp{
				Count: 2,
				List: []*protocol.Kline{
					// 锚定日 20261126 缓存 close=10300, raw close=11500 -> 偏差 1200 厘 > 10 厘
					mkBar("20261126", 11200, 11600, 11100, 11500, 1200, 1380000000),
					mkBar("20261127", 11500, 11800, 11400, 11700, 1300, 1521000000),
				},
			}, nil
		}
		_, err := getQfqKlineDayCached("SH600036", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		if srcCalls != 2 {
			t.Fatalf("接缝偏差超限应回源, 实际 srcCalls=%d", srcCalls)
		}
	})

	// 子场景D: raw 尾部无锚定日(缺口超窗) -> 拒绝追加并回源
	t.Run("missing_anchor_overlap_triggers_rebuild", func(t *testing.T) {
		srcCalls := 0
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			srcCalls++
			return baseResp, nil
		}
		_, _ = getQfqKlineDayCached("BJ920751", false, 5)
		qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
			return &protocol.XdxrResp{}, nil
		}
		qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) {
			return &protocol.KlineResp{
				Count: 1,
				List:  []*protocol.Kline{mkBar("20261127", 10300, 10600, 10200, 10500, 1000, 1050000000)},
			}, nil
		}
		_, err := getQfqKlineDayCached("BJ920751", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		if srcCalls != 2 {
			t.Fatalf("无锚定日重叠应回源, 实际 srcCalls=%d", srcCalls)
		}
	})

	// 子场景E: 回源截短被 sanity check 拦截 -> 降级返回旧缓存并带 Stale=true
	t.Run("sanity_reject_returns_stale_cache", func(t *testing.T) {
		bigList := make([]*protocol.Kline, 0, 10)
		for i := 10; i < 20; i++ {
			bigList = append(bigList, mkBar("202611"+string(rune('0'+i/10))+string(rune('0'+i%10)), 10000, 10100, 9900, 10050, 100, 100500000))
		}
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			return &protocol.KlineResp{Count: uint16(len(bigList)), List: bigList}, nil
		}
		_, err := getQfqKlineDayCached("SH600000", false, 5)
		if err != nil {
			t.Fatal(err)
		}
		// 强制 refresh, 但上游只回传 2 行 (< 10 * 0.9)
		qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
			return &protocol.KlineResp{Count: 2, List: bigList[8:]}, nil
		}
		resp, err := getQfqKlineDayCached("SH600000", true, 5)
		if err != nil {
			t.Fatal(err)
		}
		if resp.CacheMeta == nil || !resp.CacheMeta.Stale {
			t.Fatalf("截短拒绝重建应返回 Stale=true, 实际 %+v", resp.CacheMeta)
		}
		if len(resp.List) != 5 {
			t.Fatalf("降级返回旧缓存应保留 5 条, 实际 %d", len(resp.List))
		}
	})
}

func TestQfqCacheIntradayNotFrozen(t *testing.T) {
	// 盘中 10:30: 当日 bar 仅内存返回,不写入 SQLite 冻结锚定日
	setupQfqTestEnv(t, time.Date(2026, 11, 27, 10, 30, 0, 0, time.Local))

	qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
		return &protocol.KlineResp{
			Count: 2,
			List: []*protocol.Kline{
				mkBar("20261125", 10000, 10200, 9900, 10100, 1000, 1010000000),
				mkBar("20261126", 10100, 10400, 10050, 10300, 1200, 1236000000),
			},
		}, nil
	}
	if _, err := getQfqKlineDayCached("SZ300246", false, 5); err != nil {
		t.Fatal(err)
	}

	qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
		return &protocol.XdxrResp{}, nil
	}
	// 盘中价 10600
	qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) {
		return &protocol.KlineResp{
			Count: 2,
			List: []*protocol.Kline{
				mkBar("20261126", 10100, 10400, 10050, 10300, 1200, 1236000000),
				mkBar("20261127", 10300, 10700, 10250, 10600, 800, 848000000),
			},
		}, nil
	}
	respMid, err := getQfqKlineDayCached("SZ300246", false, 5)
	if err != nil {
		t.Fatal(err)
	}
	if respMid.List[len(respMid.List)-1].Close != 10600 {
		t.Fatalf("盘中应返回实时 bar, 实际 %+v", respMid.List[len(respMid.List)-1])
	}

	// 收盘后 15:30: 最终收盘价 10900 应正常落盘, 不被盘中 10600 锁死
	qfqNow = func() time.Time { return time.Date(2026, 11, 27, 15, 30, 0, 0, time.Local) }
	qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) {
		return &protocol.KlineResp{
			Count: 2,
			List: []*protocol.Kline{
				mkBar("20261126", 10100, 10400, 10050, 10300, 1200, 1236000000),
				mkBar("20261127", 10300, 11000, 10250, 10900, 2000, 2180000000),
			},
		}, nil
	}
	respClose, err := getQfqKlineDayCached("SZ300246", false, 5)
	if err != nil {
		t.Fatal(err)
	}
	if respClose.List[len(respClose.List)-1].Close != 10900 {
		t.Fatalf("收盘后应拿到终值 10900, 实际 %d", respClose.List[len(respClose.List)-1].Close)
	}

	// 验证 SQLite 锚定日已推进到 20261127
	db, err := openQfqDB("SZ300246")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, meta, ok := loadQfqCache(db, "SZ300246", 5)
	if !ok || qfqDayKey(time.Unix(meta.AnchorDate, 0)) != 20261127 {
		t.Fatalf("收盘后锚定日应为 20261127, 实际 ok=%v anchor=%v", ok, meta)
	}
}

func TestQfqCacheXdxrErrorFallsBackToSource(t *testing.T) {
	setupQfqTestEnv(t, time.Date(2026, 11, 27, 16, 0, 0, 0, time.Local))

	srcCalls := 0
	qfqFetchSource = func(code string) (*protocol.KlineResp, error) {
		srcCalls++
		return &protocol.KlineResp{
			Count: 1,
			List:  []*protocol.Kline{mkBar("20261126", 10000, 10100, 9900, 10050, 100, 100500000)},
		}, nil
	}
	if _, err := getQfqKlineDayCached("SH601318", false, 5); err != nil {
		t.Fatal(err)
	}
	qfqFetchXdxr = func(code string) (*protocol.XdxrResp, error) {
		return nil, errors.New("network timeout")
	}
	if _, err := getQfqKlineDayCached("SH601318", false, 5); err != nil {
		t.Fatal(err)
	}
	if srcCalls != 2 {
		t.Fatalf("XDXR 查询错误应保守回源, 实际 srcCalls=%d", srcCalls)
	}
}
