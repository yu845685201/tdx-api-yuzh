package main

// 前复权日K缓存模块（技术方案 V1.1 T3 + 2026-11-27 规范键/严校验修复）
//
// 设计要点:
//  1. 缓存能力只经新接口 /api/kline-qfq 暴露,既有接口一行不改
//  2. 既有 getQfqKlineDay 作为回源函数原样调用,不修改其签名与逻辑
//  3. 代码统一归一化为大写 8 位规范键(SH600519/SZ000001/BJ920751),锁/SQLite 文件/表内 code 一致,
//     与存量 6169 个 8 位缓存文件无缝兼容,并消除大小写/6位与8位分裂及沪深同号串码风险
//  4. 失效判定:XDXR 严校验(响应完整无截断、回显市场代码一致、无已生效除权/扩缩股/未知类事件)
//     + 原始域尾部锚定日重叠校验(含有限扩窗与收盘价接缝容差 <= 10 厘)
//  5. 盘中未收盘 bar 仅内存返回不冻结落盘,收盘后(>=15:05)正常追加持久化
//  6. refresh=1 旁路缓存,供调用方检测命中后的重拉与周度校准修复使用

import (
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/glebarez/go-sqlite"
	"github.com/injoyai/tdx"
	"github.com/injoyai/tdx/protocol"
)

const (
	// qfqCacheVersion 缓存逻辑版本。上游价格/解析逻辑变更时需 +1,使存量缓存自动重建
	qfqCacheVersion = 1
	// qfqTailLimit 原始尾部默认拉取条数(覆盖常规停牌、节假日等跳日)
	qfqTailLimit = 10
	// qfqMaxTailLimit 锚定日超出默认尾部时的有界扩窗上限
	qfqMaxTailLimit = 60
	// qfqAnchorPriceTol 锚定日缓存收盘价与原始收盘价允许的最大偏差(10厘=0.01元,吸收THS priceFactor四舍五入)
	qfqAnchorPriceTol protocol.Price = 10
)

// 可替换依赖钩子(生产默认直连 client/getQfqKlineDay/time.Now,单元测试可注入离线替身)
var (
	qfqDatabaseDir = tdx.DefaultDatabaseDir
	qfqFetchXdxr   = func(code string) (*protocol.XdxrResp, error) { return client.GetXdxr(code) }
	qfqFetchRawDay = func(code string, start, count uint16) (*protocol.KlineResp, error) { return client.GetKlineDay(code, start, count) }
	qfqFetchSource = func(code string) (*protocol.KlineResp, error) { return getQfqKlineDay(code) }
	qfqNow         = time.Now
)

const qfqSchema = `
CREATE TABLE IF NOT EXISTS DayKlineQfq (
	code   TEXT NOT NULL,
	date   INTEGER NOT NULL,
	open   INTEGER NOT NULL,
	high   INTEGER NOT NULL,
	low    INTEGER NOT NULL,
	close  INTEGER NOT NULL,
	volume INTEGER NOT NULL,
	amount INTEGER NOT NULL,
	PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS QfqMeta (
	code           TEXT PRIMARY KEY,
	anchor_date    INTEGER NOT NULL,
	built_at       INTEGER NOT NULL,
	last_xdxr_check INTEGER NOT NULL,
	cache_version  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS XdxrEvent (
	code     TEXT NOT NULL,
	date     INTEGER NOT NULL,
	category INTEGER NOT NULL,
	payload  TEXT,
	PRIMARY KEY (code, date, category)
);`

var (
	qfqLockMu sync.Mutex
	qfqLocks  = map[string]*sync.Mutex{}
)

// normalizeQfqCode 将输入代码归一化为大写 8 位规范键(如 SH600519/SZ000001/BJ920751)
func normalizeQfqCode(raw string) (string, protocol.Exchange, string, error) {
	exchange, number, err := protocol.ParseXdxrCode(raw)
	if err != nil {
		return "", 0, "", err
	}
	canon := strings.ToUpper(exchange.String()) + number
	return canon, exchange, number, nil
}

// qfqCodeLock 单股互斥,保护"读缓存 -> XDXR 校验 -> 追加/重建"临界区
func qfqCodeLock(code string) func() {
	qfqLockMu.Lock()
	mu, ok := qfqLocks[code]
	if !ok {
		mu = new(sync.Mutex)
		qfqLocks[code] = mu
	}
	qfqLockMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

type qfqKline struct {
	Date   int64
	Open   protocol.Price
	High   protocol.Price
	Low    protocol.Price
	Close  protocol.Price
	Volume int64
	Amount protocol.Price
}

type qfqMeta struct {
	Code          string
	AnchorDate    int64
	BuiltAt       int64
	LastXdxrCheck int64
	CacheVersion  int
}

func qfqDBPath(code string) string {
	return filepath.Join(qfqDatabaseDir, "kline", code+".db")
}

// qfqSchemaReady 已建表的数据库文件路径集合,避免每次请求重复执行 DDL
var qfqSchemaReady sync.Map

func openQfqDB(code string) (*sql.DB, error) {
	dbPath := qfqDBPath(code)
	dir := filepath.Dir(dbPath)
	if _, ok := qfqSchemaReady.Load(dbPath); !ok {
		if err := os.MkdirAll(dir, 0777); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, ok := qfqSchemaReady.Load(dbPath); !ok {
		if _, err := db.Exec(qfqSchema); err != nil {
			db.Close()
			return nil, err
		}
		qfqSchemaReady.Store(dbPath, struct{}{})
	}
	return db, nil
}

// loadQfqCache 读取缓存序列与元信息,未命中或版本不符返回 false
// tail>0 时多读 1 条(tail+1),确保截取后首条 K 线的 Last(昨收)准确非零
func loadQfqCache(db *sql.DB, code string, tail int) ([]*qfqKline, *qfqMeta, bool) {
	meta := new(qfqMeta)
	err := db.QueryRow(
		`SELECT code,anchor_date,built_at,last_xdxr_check,cache_version FROM QfqMeta WHERE code=?`, code,
	).Scan(&meta.Code, &meta.AnchorDate, &meta.BuiltAt, &meta.LastXdxrCheck, &meta.CacheVersion)
	if err != nil {
		return nil, nil, false
	}
	if meta.CacheVersion != qfqCacheVersion {
		return nil, nil, false
	}

	var rows *sql.Rows
	var err2 error
	if tail > 0 {
		rows, err2 = db.Query(
			`SELECT * FROM (SELECT date,open,high,low,close,volume,amount FROM DayKlineQfq WHERE code=? ORDER BY date DESC LIMIT ?) ORDER BY date`, code, tail+1)
	} else {
		rows, err2 = db.Query(
			`SELECT date,open,high,low,close,volume,amount FROM DayKlineQfq WHERE code=? ORDER BY date`, code)
	}
	if err2 != nil {
		return nil, nil, false
	}
	defer rows.Close()

	ls := make([]*qfqKline, 0, 512)
	for rows.Next() {
		k := new(qfqKline)
		if err := rows.Scan(&k.Date, &k.Open, &k.High, &k.Low, &k.Close, &k.Volume, &k.Amount); err != nil {
			return nil, nil, false
		}
		ls = append(ls, k)
	}
	if len(ls) == 0 {
		return nil, nil, false
	}
	return ls, meta, true
}

// rebuildQfqCache 用回源结果整股重建缓存并重设锚定日
func rebuildQfqCache(db *sql.DB, code string, resp *protocol.KlineResp) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`DELETE FROM DayKlineQfq WHERE code=?`, code); err != nil {
		return err
	}
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO DayKlineQfq(code,date,open,high,low,close,volume,amount) VALUES(?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	anchor := int64(0)
	for _, v := range resp.List {
		unix := v.Time.Unix()
		if _, err := stmt.Exec(code, unix, v.Open, v.High, v.Low, v.Close, v.Volume, v.Amount); err != nil {
			return err
		}
		if unix > anchor {
			anchor = unix
		}
	}
	stmt.Close()

	nowUnix := qfqNow().Unix()
	if _, err := tx.Exec(
		`INSERT OR REPLACE INTO QfqMeta(code,anchor_date,built_at,last_xdxr_check,cache_version) VALUES(?,?,?,?,?)`,
		code, anchor, nowUnix, nowUnix, qfqCacheVersion); err != nil {
		return err
	}
	return tx.Commit()
}

// appendQfqBars 追加新 bar(无除权时 qfq == raw)并推进锚定日,保留原 built_at
func appendQfqBars(db *sql.DB, code string, bars []*protocol.Kline, newAnchor int64) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO DayKlineQfq(code,date,open,high,low,close,volume,amount) VALUES(?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, v := range bars {
		if _, err := stmt.Exec(code, v.Time.Unix(), v.Open, v.High, v.Low, v.Close, v.Volume, v.Amount); err != nil {
			return err
		}
	}
	stmt.Close()

	nowUnix := qfqNow().Unix()
	if _, err := tx.Exec(
		`UPDATE QfqMeta SET anchor_date=?, last_xdxr_check=? WHERE code=?`,
		newAnchor, nowUnix, code); err != nil {
		return err
	}
	return tx.Commit()
}

// saveXdxrEvents 记录除权除息事件(供后续 float_share 刷新信号使用)
func saveXdxrEvents(db *sql.DB, code string, resp *protocol.XdxrResp) {
	if resp == nil || len(resp.List) == 0 {
		return
	}
	// 单事务写入:避免每条 INSERT 各自 fsync
	tx, err := db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO XdxrEvent(code,date,category,payload) VALUES(?,?,?,?)`)
	if err != nil {
		return
	}
	defer stmt.Close()
	for _, v := range resp.List {
		if _, err := stmt.Exec(code, v.Date.Unix(), int(v.Category), v.String()); err != nil {
			return
		}
	}
	stmt.Close()
	_ = tx.Commit()
}

// checkEffectiveXdxr 锚定日之后是否存在已生效的可能影响价格事件
// 查询失败、短包/截断、回显市场代码不匹配时均保守返回 true(走回源)
func checkEffectiveXdxr(db *sql.DB, canonCode string, exchange protocol.Exchange, number string, anchor time.Time) (bool, string) {
	resp, err := qfqFetchXdxr(canonCode)
	if err != nil {
		log.Printf("[qfq] XDXR 查询失败 %s: %v", canonCode, err)
		return true, "xdxr_err"
	}
	if resp == nil || resp.Truncated {
		log.Printf("[qfq] XDXR 响应不完整/截断 %s, 触发回源", canonCode)
		return true, "xdxr_truncated"
	}
	if resp.HasEchoMismatch(exchange, number) {
		log.Printf("[qfq] XDXR 回显市场/代码不匹配 %s, 触发回源", canonCode)
		return true, "xdxr_echo_mismatch"
	}
	saveXdxrEvents(db, canonCode, resp)
	events := resp.PriceAffectingEventsSince(anchor, qfqNow())
	if len(events) > 0 {
		log.Printf("[qfq] %s 检测到 %d 条价格相关除权事件(首条 %s), 缓存失效", canonCode, len(events), events[0].String())
		return true, "xdxr_event"
	}
	return false, ""
}

func qfqDayKey(t time.Time) int {
	y, m, d := t.Date()
	return y*10000 + int(m)*100 + d
}

// isBarFinalized 判断某交易日 K 线是否已收盘定格(非盘中实时 bar)
func isBarFinalized(barTime, now time.Time) bool {
	barDay := qfqDayKey(barTime)
	todayDay := qfqDayKey(now)
	if barDay < todayDay {
		return true
	}
	if barDay > todayDay {
		return false
	}
	// 当日 15:05 及之后视为已收盘定格
	return now.Hour() > 15 || (now.Hour() == 15 && now.Minute() >= 5)
}

func findBarByDay(ls []*protocol.Kline, targetDay int) *protocol.Kline {
	for _, v := range ls {
		if v != nil && qfqDayKey(v.Time) == targetDay {
			return v
		}
	}
	return nil
}

// fetchValidatedRawAppend 拉取原始日K尾部并执行连续性与接缝校验:
//  1. 必须在 raw 尾部找到缓存锚定日(超出默认10根时有界扩窗至60根,仍未找到则回源防漏日)
//  2. 锚定日缓存收盘价与 raw 收盘价差必须在容差内(<=10厘=0.01元),防漏除权或历史重述
//  3. 新增 bar 按自然日严格递增且收盘价有效
func fetchValidatedRawAppend(canonCode string, cachedLast *qfqKline, anchorUnix int64) ([]*protocol.Kline, bool, string) {
	anchorDay := qfqDayKey(time.Unix(anchorUnix, 0))
	rawResp, err := qfqFetchRawDay(canonCode, 0, qfqTailLimit)
	if err != nil || rawResp == nil || len(rawResp.List) == 0 {
		if err != nil {
			log.Printf("[qfq] 原始尾部拉取失败 %s: %v", canonCode, err)
		}
		return nil, false, "raw_tail_err"
	}

	anchorBar := findBarByDay(rawResp.List, anchorDay)
	if anchorBar == nil && len(rawResp.List) >= qfqTailLimit && qfqDayKey(rawResp.List[0].Time) > anchorDay {
		// 距上次锚定超过默认窗口: 有界扩窗一次
		if wider, err2 := qfqFetchRawDay(canonCode, 0, qfqMaxTailLimit); err2 == nil && wider != nil && len(wider.List) > 0 {
			rawResp = wider
			anchorBar = findBarByDay(rawResp.List, anchorDay)
		}
	}
	if anchorBar == nil {
		log.Printf("[qfq] %s 原始尾部未包含锚定日(%d), 触发回源", canonCode, anchorDay)
		return nil, false, "no_anchor_overlap"
	}

	// 同日接缝校验: 无除权时锚定日 qfq 应等于 raw
	diff := cachedLast.Close - anchorBar.Close
	if diff < 0 {
		diff = -diff
	}
	if diff > qfqAnchorPriceTol {
		log.Printf("[qfq] %s 锚定日(%d)收盘价接缝偏差超限: cache=%d raw=%d diff=%d, 触发回源",
			canonCode, anchorDay, cachedLast.Close, anchorBar.Close, diff)
		return nil, false, "seam_price_mismatch"
	}

	// 收集锚定日之后的严格递增新 bar
	newBars := make([]*protocol.Kline, 0, len(rawResp.List))
	prevDay := anchorDay
	for _, v := range rawResp.List {
		if v == nil {
			continue
		}
		d := qfqDayKey(v.Time)
		if d <= anchorDay {
			continue
		}
		if d <= prevDay || v.Close <= 0 {
			log.Printf("[qfq] %s 原始尾部日期非单调或价格无效(day=%d prev=%d close=%d), 触发回源",
				canonCode, d, prevDay, v.Close)
			return nil, false, "raw_tail_invalid"
		}
		prevDay = d
		newBars = append(newBars, v)
	}
	return newBars, true, ""
}

// buildQfqResp 缓存行转响应,Last 按上一条 close 填充(与 getQfqKlineDay 行为一致)
func buildQfqResp(ls []*qfqKline) *protocol.KlineResp {
	resp := &protocol.KlineResp{
		Count: uint16(len(ls)),
		List:  make([]*protocol.Kline, 0, len(ls)),
	}
	var last protocol.Price
	for _, v := range ls {
		resp.List = append(resp.List, &protocol.Kline{
			Last:   last,
			Open:   v.Open,
			High:   v.High,
			Low:    v.Low,
			Close:  v.Close,
			Volume: v.Volume,
			Amount: v.Amount,
			Time:   time.Unix(v.Date, 0),
		})
		last = v.Close
	}
	return resp
}

// sliceQfqResp 按需裁剪尾部 limit 条(保留已计算好的 Last)
func sliceQfqResp(resp *protocol.KlineResp, limit int) *protocol.KlineResp {
	if resp == nil || limit <= 0 || len(resp.List) <= limit {
		return resp
	}
	resp.List = resp.List[len(resp.List)-limit:]
	resp.Count = uint16(len(resp.List))
	return resp
}

// mergeAppended 把追加的 bar 接在缓存序列尾部(Last 由 buildQfqResp 统一重算)
func mergeAppended(cached []*qfqKline, bars []*protocol.Kline) []*qfqKline {
	for _, v := range bars {
		cached = append(cached, &qfqKline{
			Date:   v.Time.Unix(),
			Open:   v.Open,
			High:   v.High,
			Low:    v.Low,
			Close:  v.Close,
			Volume: v.Volume,
			Amount: v.Amount,
		})
	}
	return cached
}

// getQfqKlineDayCached 缓存优先的前复权日K服务
// refresh=true 时绕过缓存回源并重建缓存
func getQfqKlineDayCached(code string, refresh bool, tail int) (*protocol.KlineResp, error) {
	start := time.Now()
	canonCode, exchange, number, err := normalizeQfqCode(code)
	if err != nil {
		return nil, fmt.Errorf("无效证券代码 %q: %w", code, err)
	}

	outcome := "MISS"
	missReason := "cold"
	appendedCount := 0
	defer func() {
		log.Printf("[qfq] %s result=%s reason=%s appended=%d refresh=%v 耗时=%v",
			canonCode, outcome, missReason, appendedCount, refresh, time.Since(start))
	}()

	unlock := qfqCodeLock(canonCode)
	defer unlock()

	db, err := openQfqDB(canonCode)
	if err != nil {
		log.Printf("[qfq] 打开缓存库失败 %s: %v", canonCode, err)
		missReason = "db_open_err"
		// 缓存库不可用不影响主流程,退化为回源
		resp, err2 := qfqFetchSource(canonCode)
		return sliceQfqResp(resp, tail), err2
	}
	defer db.Close()

	if refresh {
		missReason = "refresh"
	} else if cached, meta, ok := loadQfqCache(db, canonCode, tail); ok {
		cachedLast := cached[len(cached)-1]
		invalidated, xdxrReason := checkEffectiveXdxr(db, canonCode, exchange, number, time.Unix(meta.AnchorDate, 0))
		if invalidated {
			missReason = xdxrReason
		} else {
			newBars, valid, rawReason := fetchValidatedRawAppend(canonCode, cachedLast, meta.AnchorDate)
			if valid {
				now := qfqNow()
				persistBars := make([]*protocol.Kline, 0, len(newBars))
				for _, b := range newBars {
					if isBarFinalized(b.Time, now) {
						persistBars = append(persistBars, b)
					}
				}
				if len(persistBars) > 0 {
					if err := appendQfqBars(db, canonCode, persistBars, persistBars[len(persistBars)-1].Time.Unix()); err != nil {
						log.Printf("[qfq] 追加缓存失败 %s: %v", canonCode, err)
					}
				} else if err := touchQfqMeta(db, canonCode, meta.AnchorDate); err != nil {
					log.Printf("[qfq] 更新校验时间失败 %s: %v", canonCode, err)
				}
				if len(newBars) > 0 {
					cached = mergeAppended(cached, newBars)
				}
				outcome = "HIT"
				missReason = "ok"
				appendedCount = len(newBars)
				return sliceQfqResp(buildQfqResp(cached), tail), nil
			}
			missReason = rawReason
		}
	}

	// 回源:直接复用既有实现(THS 全量 + TDX amount 合并)
	resp, err := qfqFetchSource(canonCode)
	if err != nil {
		return nil, err
	}
	// 批次4（数据采集链路耗时优化技术方案 V1.1 §3.3）：只在解析成功且非空时更新缓存，
	// 已有有效缓存受保护——上游返回空列表（THS 改版/风控空页）不得清空既有缓存
	if resp == nil || len(resp.List) == 0 {
		log.Printf("[qfq] %s 回源结果为空，保留既有缓存不重建", canonCode)
		if resp == nil {
			if cached, meta, ok := loadQfqCache(db, canonCode, tail); ok {
				outcome = "STALE"
				missReason = "empty_source"
				return withQfqCacheMeta(sliceQfqResp(buildQfqResp(cached), tail), meta, true), nil
			}
			return nil, fmt.Errorf("回源结果为空且无有效缓存")
		}
		return resp, nil
	}
	// 限流方案 20261120 §3 P0：截短/倒退防护——回源结果与既有缓存比对，
	// 疑似截短（行数骤减）或历史倒退（锚点回退）时拒绝重建：仅完整响应通过
	// 校验后才替换缓存；旧缓存继续服务并带 stale 标注（当日数据与待补核销
	// 须以实际日期为准，调用方不应把 stale 响应记作当日已齐）
	if reason := qfqRebuildSanityCheck(db, canonCode, resp); reason != "" {
		log.Printf("[qfq] %s 回源结果疑似异常，保留既有缓存不重建: %s", canonCode, reason)
		if cached, meta, ok := loadQfqCache(db, canonCode, tail); ok {
			outcome = "STALE"
			missReason = "sanity_reject"
			return withQfqCacheMeta(sliceQfqResp(buildQfqResp(cached), tail), meta, true), nil
		}
		return sliceQfqResp(resp, tail), nil
	}
	if err := rebuildQfqCache(db, canonCode, resp); err != nil {
		log.Printf("[qfq] 重建缓存失败 %s: %v", canonCode, err)
	}
	return sliceQfqResp(resp, tail), nil
}

// qfqRebuildSanityCheck 重建前 sanity（限流方案 20261120 §3 P0）：
// 与既有缓存比对行数与锚点。返回拒绝原因，空串=放行。
// 无既有缓存时无从比对，放行（冷启动）。
// 行数守卫与 Python 侧 replace_his_kline_day 的 0.9 比例同口径（kline_day_replace_min_ratio）。
func qfqRebuildSanityCheck(db *sql.DB, code string, resp *protocol.KlineResp) string {
	var oldCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM DayKlineQfq WHERE code=?`, code).Scan(&oldCount); err != nil || oldCount == 0 {
		return "" // 无既有缓存/查询失败：放行（冷启动或无可比对基线）
	}
	var oldAnchor int64
	_ = db.QueryRow(`SELECT COALESCE(MAX(anchor_date),0) FROM QfqMeta WHERE code=?`, code).Scan(&oldAnchor)

	newCount := len(resp.List)
	var newAnchor int64 = 0
	for _, v := range resp.List {
		if u := v.Time.Unix(); u > newAnchor {
			newAnchor = u
		}
	}
	if newCount*10 < oldCount*9 {
		return fmt.Sprintf("疑似截短: 新 %d 行 < 旧 %d 行×0.9", newCount, oldCount)
	}
	if oldAnchor > 0 && newAnchor < oldAnchor {
		return fmt.Sprintf("历史倒退: 新锚点 %d < 旧锚点 %d", newAnchor, oldAnchor)
	}
	return ""
}

// withQfqCacheMeta 为缓存降级服务附上元信息标注（stale=true）
func withQfqCacheMeta(resp *protocol.KlineResp, meta *qfqMeta, stale bool) *protocol.KlineResp {
	if resp == nil {
		return nil
	}
	if meta != nil {
		resp.CacheMeta = &protocol.KlineCacheMeta{
			AnchorDate: meta.AnchorDate,
			Stale:      stale,
			BuiltAt:    meta.BuiltAt,
		}
	}
	return resp
}

// touchQfqMeta 无新增 bar 时仅刷新校验时间(保留原 built_at)
func touchQfqMeta(db *sql.DB, code string, anchor int64) error {
	nowUnix := qfqNow().Unix()
	_, err := db.Exec(
		`UPDATE QfqMeta SET anchor_date=?, last_xdxr_check=? WHERE code=?`,
		anchor, nowUnix, code)
	return err
}

// handleGetKlineQfq 前复权K线(缓存优先)
// GET /api/kline-qfq?code=000001&type=day|week|month&limit=N&refresh=1
func handleGetKlineQfq(w http.ResponseWriter, r *http.Request) {
	code := r.URL.Query().Get("code")
	klineType := r.URL.Query().Get("type")
	limitStr := strings.TrimSpace(r.URL.Query().Get("limit"))
	refresh := strings.TrimSpace(r.URL.Query().Get("refresh")) == "1"

	if strings.TrimSpace(code) == "" {
		errorResponse(w, "股票代码不能为空")
		return
	}

	limit := 0
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	// week/month 需要完整日序列做转换,只有 day 支持尾部裁剪
	tail := 0
	if limit > 0 && (klineType == "day" || klineType == "") {
		tail = limit
	}

	resp, err := getQfqKlineDayCached(code, refresh, tail)
	if err != nil {
		errorResponse(w, fmt.Sprintf("获取K线失败: %v", err))
		return
	}

	switch klineType {
	case "week":
		resp = convertToWeekKline(resp)
	case "month":
		resp = convertToMonthKline(resp)
	}

	if limit > 0 && len(resp.List) > limit {
		resp.List = resp.List[len(resp.List)-limit:]
		resp.Count = uint16(limit)
	}

	successResponse(w, resp)
}
