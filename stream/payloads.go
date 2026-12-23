package stream

import (
	"encoding/json"
	"errors"
	"math/big"
	"time"
)

// Kind names the shape of an event's data.
type Kind string

// The kinds the contract defines. An event of a kind not listed here arrives with a nil Data
// and its payload in Raw.
const (
	KindTrade       Kind = "trade"
	KindLeg         Kind = "leg"
	KindPnl         Kind = "pnl"
	KindTransfer    Kind = "transfer"
	KindLiquidity   Kind = "liquidity"
	KindSafety      Kind = "safety"
	KindPoolCreated Kind = "pool_created"
	KindGraduation  Kind = "graduation"
	KindCurve       Kind = "curve"
	KindCurveCross  Kind = "curve_cross"
	KindPrice       Kind = "price"
	KindPoolUpdate  Kind = "pool_update"
	KindTokenUpdate Kind = "token_update"
	KindCandle      Kind = "candle"
	KindMintStats   Kind = "mint_stats"
	KindPoolStats   Kind = "pool_stats"
	KindVolume      Kind = "volume"
)

// Payload is the decoded data of an Event: one of *Trade, *Leg, *Pnl, *Transfer, *Liquidity,
// *Safety, *PoolCreated, *Graduation, *Curve, *CurveCross, *Price, *PoolUpdate, *TokenUpdate,
// *Candle, *MintStats, *PoolStats or *Volume.
type Payload interface {
	payload()
}

var payloadOf = map[Kind]func() Payload{
	KindTrade:       func() Payload { return new(Trade) },
	KindLeg:         func() Payload { return new(Leg) },
	KindPnl:         func() Payload { return new(Pnl) },
	KindTransfer:    func() Payload { return new(Transfer) },
	KindLiquidity:   func() Payload { return new(Liquidity) },
	KindSafety:      func() Payload { return new(Safety) },
	KindPoolCreated: func() Payload { return new(PoolCreated) },
	KindGraduation:  func() Payload { return new(Graduation) },
	KindCurve:       func() Payload { return new(Curve) },
	KindCurveCross:  func() Payload { return new(CurveCross) },
	KindPrice:       func() Payload { return new(Price) },
	KindPoolUpdate:  func() Payload { return new(PoolUpdate) },
	KindTokenUpdate: func() Payload { return new(TokenUpdate) },
	KindCandle:      func() Payload { return new(Candle) },
	KindMintStats:   func() Payload { return new(MintStats) },
	KindPoolStats:   func() Payload { return new(PoolStats) },
	KindVolume:      func() Payload { return new(Volume) },
}

// Money is a figure in both currencies, stamped at execution: SOL in lamports and USD in
// micro-USD. Each is nil where the figure could not be priced in that currency, which is never
// the same as 0.
type Money struct {
	SOL *int64 `json:"sol"`
	USD *int64 `json:"usd"`
}

// CurveAmount is a curve quantity held whole: a decimal string of digits on the wire, in the
// curve measure's unit (a token's raw units, or a Q64.64 sqrt price), that can exceed 2^64.
type CurveAmount big.Int

// Int returns the quantity as a *big.Int sharing its storage.
func (a *CurveAmount) Int() *big.Int { return (*big.Int)(a) }

// String returns the quantity's decimal digits.
func (a *CurveAmount) String() string { return a.Int().String() }

// MarshalJSON writes the quantity as a decimal string.
func (a *CurveAmount) MarshalJSON() ([]byte, error) {
	b := append([]byte{'"'}, a.Int().String()...)
	return append(b, '"'), nil
}

// UnmarshalJSON reads a decimal string of digits.
func (a *CurveAmount) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New("pulsight stream: a curve amount is a decimal string")
	}
	if s == "" {
		return errors.New("pulsight stream: a curve amount has at least one digit")
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return errors.New("pulsight stream: a curve amount holds digits only")
		}
	}
	a.Int().SetString(s, 10)
	return nil
}

// Position is a chain position: a slot and a transaction's index in its block.
type Position struct {
	Slot    uint64 `json:"slot"`
	TxIndex uint32 `json:"tx_index"`
}

// Timing is the t object every event carries on a stream opened WithTiming. Each figure is
// microseconds since the Unix epoch on the server's clock.
type Timing struct {
	// IngestUS is when the ledger received the transaction the event reports; nil when the
	// ledger did not stamp it.
	IngestUS *int64 `json:"ingest_us"`
	// IngestErrUS is the uncertainty of IngestUS's conversion to the server's clock; nil when
	// the server holds no measurement, and IngestUS is then on the ledger's clock.
	IngestErrUS *int64 `json:"ingest_err_us"`
	// FanoutUS is when the server encoded the message.
	FanoutUS int64 `json:"fanout_us"`
}

// Hop is one pool a trade crossed.
type Hop struct {
	PoolID    uint64 `json:"pool_id"`
	MintInID  uint64 `json:"mint_in_id"`
	MintOutID uint64 `json:"mint_out_id"`
}

// Costs are what a transaction's payer paid, once per transaction and payer.
type Costs struct {
	Payer         string `json:"payer"`
	BaseFee       Money  `json:"base_fee"`
	PriorityFee   Money  `json:"priority_fee"`
	Tip           Money  `json:"tip"`
	TipService    string `json:"tip_service"`
	DexFee        Money  `json:"dex_fee"`
	CashbackOnTop Money  `json:"cashback_on_top"`
	PlatformFee   Money  `json:"platform_fee"`
	Platform      string `json:"platform"`
	TopUp         Money  `json:"topup"`
	RentPaid      Money  `json:"rent_paid"`
	RentRefunded  Money  `json:"rent_refunded"`
}

// Arb is the arbitrage a trade row books.
type Arb struct {
	Kind     string `json:"kind"`
	TakeHome Money  `json:"take_home"`
	Funding  Money  `json:"funding"`
	Gross    Money  `json:"gross"`
	Notional Money  `json:"notional"`
	Priced   bool   `json:"priced"`
	Pools    int    `json:"pools"`
	// Program is the program the transaction is booked to, nil when it has none.
	Program *string `json:"program,omitempty"`
	// ComputeUnits is what the whole transaction consumed, nil when the frame does not say.
	ComputeUnits *uint32 `json:"compute_units,omitempty"`
}

// Trade is one trader's net change in one token in one transaction (kind trade). Qty is
// signed and can exceed 64 bits.
type Trade struct {
	Key              string   `json:"key"`
	Slot             uint64   `json:"slot"`
	TxIndex          uint32   `json:"tx_index"`
	TSMs             int64    `json:"ts_ms"`
	Signature        string   `json:"signature"`
	Trader           string   `json:"trader"`
	Attribution      string   `json:"attribution"`
	Mint             string   `json:"mint"`
	MintID           uint64   `json:"mint_id"`
	Decimals         uint8    `json:"decimals"`
	Kind             string   `json:"kind"`
	Qty              *big.Int `json:"qty"`
	Value            Money    `json:"value"`
	SolUSD           float64  `json:"sol_usd"`
	VSource          string   `json:"v_source"`
	PriceSource      string   `json:"price_source"`
	PriceAgeMs       int64    `json:"price_age_ms"`
	CounterMint      *string  `json:"counter_mint"`
	CounterMintID    uint64   `json:"counter_mint_id"`
	CounterAmount    uint64   `json:"counter_amount"`
	CarryFromMint    *string  `json:"carry_from_mint"`
	CarryFromMintID  uint64   `json:"carry_from_mint_id"`
	PrimaryPool      *string  `json:"primary_pool"`
	PrimaryPoolID    uint64   `json:"primary_pool_id"`
	Route            []Hop    `json:"route"`
	Costs            *Costs   `json:"costs"`
	IsArb            bool     `json:"is_arb"`
	Arb              *Arb     `json:"arb"`
	Realized         *Money   `json:"realized"`
	CashbackAccrued  Money    `json:"cashback_accrued"`
	Fees             Money    `json:"fees"`
	SolPostLamports  uint64   `json:"sol_post_lamports"`
	WsolPostLamports uint64   `json:"wsol_post_lamports"`
	Flags            uint32   `json:"flags"`
}

// Leg is one swap leg on one pool (kind leg). Amounts and reserves are raw units; prices are
// per raw unit, nil where unpriced.
type Leg struct {
	Key              string   `json:"key"`
	Slot             uint64   `json:"slot"`
	TxIndex          uint32   `json:"tx_index"`
	IxIndex          uint32   `json:"ix_index"`
	TSMs             int64    `json:"ts_ms"`
	Signature        string   `json:"signature"`
	Pool             *string  `json:"pool"`
	PoolID           uint64   `json:"pool_id"`
	Dex              string   `json:"dex"`
	Trader           string   `json:"trader"`
	Attribution      string   `json:"attribution"`
	IsBuy            bool     `json:"is_buy"`
	Mint             string   `json:"mint"`
	MintID           uint64   `json:"mint_id"`
	QuoteMint        *string  `json:"quote_mint"`
	QuoteMintID      uint64   `json:"quote_mint_id"`
	BaseAmount       uint64   `json:"base_amount"`
	QuoteAmount      uint64   `json:"quote_amount"`
	BaseReservePre   uint64   `json:"base_reserve_pre"`
	QuoteReservePre  uint64   `json:"quote_reserve_pre"`
	BaseReservePost  uint64   `json:"base_reserve_post"`
	QuoteReservePost uint64   `json:"quote_reserve_post"`
	PriceQuote       *float64 `json:"price_quote"`
	PriceSol         *float64 `json:"price_sol"`
	PriceUSD         *float64 `json:"price_usd"`
	PriceSource      string   `json:"price_source"`
	Value            Money    `json:"value"`
	Depth            Money    `json:"depth"`
	VenueFee         uint64   `json:"venue_fee"`
	VenueFeeMintID   uint64   `json:"venue_fee_mint_id"`
	SwapFeeBps       int      `json:"swap_fee_bps"`
	Flags            uint32   `json:"flags"`
}

// Pnl is a position fold step of one wallet in one token (kind pnl).
type Pnl struct {
	Key           string  `json:"key"`
	Slot          uint64  `json:"slot"`
	TxIndex       uint32  `json:"tx_index"`
	Trader        string  `json:"trader"`
	Mint          string  `json:"mint"`
	MintID        uint64  `json:"mint_id"`
	Version       uint64  `json:"version"`
	Realized      Money   `json:"realized"`
	BasisDelta    Money   `json:"basis_delta"`
	CarryToMint   *string `json:"carry_to_mint"`
	CarryToMintID uint64  `json:"carry_to_mint_id"`
	CarryBasis    Money   `json:"carry_basis"`
	UnknownCost   bool    `json:"unknown_cost"`
	Oversold      bool    `json:"oversold"`
	WithoutBuy    bool    `json:"without_buy"`
}

// Transfer is a token movement between owners, a mint or a burn (kind transfer).
type Transfer struct {
	Key         string  `json:"key"`
	Slot        uint64  `json:"slot"`
	TxIndex     uint32  `json:"tx_index"`
	Ordinal     uint32  `json:"ordinal"`
	TSMs        int64   `json:"ts_ms"`
	Signature   string  `json:"signature"`
	Mint        string  `json:"mint"`
	MintID      uint64  `json:"mint_id"`
	Kind        string  `json:"kind"`
	FromOwner   *string `json:"from_owner"`
	ToOwner     *string `json:"to_owner"`
	FromAccount *string `json:"from_account"`
	ToAccount   *string `json:"to_account"`
	Amount      uint64  `json:"amount"`
	SameOwner   bool    `json:"same_owner"`
}

// Liquidity is a deposit, withdrawal or LP burn on a pool (kind liquidity).
type Liquidity struct {
	Key         string  `json:"key"`
	Slot        uint64  `json:"slot"`
	TxIndex     uint32  `json:"tx_index"`
	IxIndex     uint32  `json:"ix_index"`
	TSMs        int64   `json:"ts_ms"`
	Signature   string  `json:"signature"`
	Pool        string  `json:"pool"`
	PoolID      uint64  `json:"pool_id"`
	Dex         string  `json:"dex"`
	Mint        string  `json:"mint"`
	MintID      uint64  `json:"mint_id"`
	QuoteMint   *string `json:"quote_mint"`
	QuoteMintID uint64  `json:"quote_mint_id"`
	Signer      string  `json:"signer"`
	Op          string  `json:"op"`
	BaseAmount  uint64  `json:"base_amount"`
	QuoteAmount uint64  `json:"quote_amount"`
	LPMint      *string `json:"lp_mint"`
	LPAmount    uint64  `json:"lp_amount"`
	Value       Money   `json:"value"`
	Flags       uint32  `json:"flags"`
}

// Safety is a burn, an authority change, a freeze, a thaw or a mint of a token (kind safety).
type Safety struct {
	Key           string  `json:"key"`
	Slot          uint64  `json:"slot"`
	TxIndex       uint32  `json:"tx_index"`
	IxIndex       uint32  `json:"ix_index"`
	TSMs          int64   `json:"ts_ms"`
	Signature     string  `json:"signature"`
	Mint          string  `json:"mint"`
	MintID        uint64  `json:"mint_id"`
	Kind          string  `json:"kind"`
	AuthorityType *string `json:"authority_type"`
	NewAuthority  *string `json:"new_authority"`
	Account       *string `json:"account"`
	Amount        uint64  `json:"amount"`
	Signer        *string `json:"signer"`
}

// PoolCreated is a pool's creation (kind pool_created).
type PoolCreated struct {
	Key          string      `json:"key"`
	Slot         uint64      `json:"slot"`
	TxIndex      uint32      `json:"tx_index"`
	IxIndex      uint32      `json:"ix_index"`
	TSMs         int64       `json:"ts_ms"`
	Signature    string      `json:"signature"`
	Mint         string      `json:"mint"`
	MintID       uint64      `json:"mint_id"`
	Decimals     uint8       `json:"decimals"`
	TokenProgram *string     `json:"token_program"`
	Pool         string      `json:"pool"`
	PoolID       uint64      `json:"pool_id"`
	Dex          string      `json:"dex"`
	QuoteMint    *string     `json:"quote_mint"`
	QuoteMintID  *uint64     `json:"quote_mint_id"`
	InitialBase  *uint64     `json:"initial_base"`
	InitialQuote *uint64     `json:"initial_quote"`
	Creator      *string     `json:"creator"`
	MintCreated  bool        `json:"mint_created"`
	PoolType     *string     `json:"pool_type"`
	Launch       *PoolLaunch `json:"launch"`
}

// PoolLaunch is a launch pool's terms. InitialSqrtPrice is never nil.
type PoolLaunch struct {
	InitialSqrtPrice           *CurveAmount  `json:"initial_sqrt_price"`
	ActivationType             string        `json:"activation_type"`
	ActivationPoint            uint64        `json:"activation_point"`
	Phases                     []LaunchPhase `json:"phases"`
	WhitelistedSwap            *string       `json:"whitelisted_swap"`
	WhitelistedAddLiquidity    *string       `json:"whitelisted_add_liquidity"`
	WhitelistedRemoveLiquidity *string       `json:"whitelisted_remove_liquidity"`
}

// LaunchPhase is one phase of a launch pool. Each point is set only for the mode that names it.
type LaunchPhase struct {
	Mode                 string  `json:"mode"`
	TargetIncreaseBps    *uint64 `json:"target_increase_bps,omitempty"`
	SwapPoint            *uint64 `json:"swap_point,omitempty"`
	AddLiquidityPoint    *uint64 `json:"add_liquidity_point,omitempty"`
	RemoveLiquidityPoint *uint64 `json:"remove_liquidity_point,omitempty"`
}

// Graduation is a token's move from its launch pool to its AMM pool (kind graduation).
type Graduation struct {
	Key        string  `json:"key"`
	Slot       uint64  `json:"slot"`
	TxIndex    uint32  `json:"tx_index"`
	IxIndex    uint32  `json:"ix_index"`
	TSMs       int64   `json:"ts_ms"`
	Signature  string  `json:"signature"`
	Mint       string  `json:"mint"`
	MintID     uint64  `json:"mint_id"`
	FromPool   *string `json:"from_pool"`
	FromPoolID uint64  `json:"from_pool_id"`
	FromDex    string  `json:"from_dex"`
	ToPool     string  `json:"to_pool"`
	ToPoolID   uint64  `json:"to_pool_id"`
	ToDex      string  `json:"to_dex"`
}

// Curve is a launch curve's progress (kind curve). Done and Target are nil when the curve's
// measure cannot be read; ProgressPct is nil when unknown.
type Curve struct {
	Key               string       `json:"key"`
	Slot              uint64       `json:"slot"`
	TxIndex           uint32       `json:"tx_index"`
	IxIndex           uint32       `json:"ix_index"`
	TSMs              int64        `json:"ts_ms"`
	Signature         string       `json:"signature"`
	Mint              string       `json:"mint"`
	MintID            uint64       `json:"mint_id"`
	Pool              string       `json:"pool"`
	PoolID            uint64       `json:"pool_id"`
	Dex               string       `json:"dex"`
	Config            *string      `json:"config"`
	QuoteMint         *string      `json:"quote_mint"`
	QuoteMintID       uint64       `json:"quote_mint_id"`
	Measure           string       `json:"measure"`
	Done              *CurveAmount `json:"done"`
	Target            *CurveAmount `json:"target"`
	ProgressPct       *float64     `json:"progress_pct"`
	Complete          bool         `json:"complete"`
	QuoteReserve      *uint64      `json:"quote_reserve"`
	QuoteReserveValue *Money       `json:"quote_reserve_value"`
	TargetValue       *Money       `json:"target_value"`
	TargetIncreaseBps *uint64      `json:"target_increase_bps"`
	ToDex             *string      `json:"to_dex"`
}

// CurveCross is a curve crossing the progress threshold its room names (kind curve_cross).
type CurveCross struct {
	Curve
	ThresholdPct int `json:"threshold_pct"`
}

// Price is a token's or a pool's price (kind price), per raw unit, nil where unpriced.
type Price struct {
	Slot       uint64   `json:"slot"`
	TxIndex    uint32   `json:"tx_index"`
	IxIndex    uint32   `json:"ix_index"`
	TSMs       int64    `json:"ts_ms"`
	Mint       string   `json:"mint"`
	Pool       string   `json:"pool"`
	Dex        string   `json:"dex"`
	QuoteMint  *string  `json:"quote_mint"`
	Basis      string   `json:"basis"`
	PriceQuote *float64 `json:"price_quote"`
	PriceSol   *float64 `json:"price_sol"`
	PriceUSD   *float64 `json:"price_usd"`
}

// PoolUpdate is a pool's state after its latest swap (kind pool_update).
type PoolUpdate struct {
	Slot         uint64   `json:"slot"`
	TxIndex      uint32   `json:"tx_index"`
	IxIndex      uint32   `json:"ix_index"`
	TSMs         int64    `json:"ts_ms"`
	Pool         string   `json:"pool"`
	Dex          string   `json:"dex"`
	Mint         string   `json:"mint"`
	QuoteMint    *string  `json:"quote_mint"`
	BaseReserve  uint64   `json:"base_reserve"`
	QuoteReserve uint64   `json:"quote_reserve"`
	Depth        Money    `json:"depth"`
	PriceQuote   *float64 `json:"price_quote"`
	PriceSol     *float64 `json:"price_sol"`
	PriceUSD     *float64 `json:"price_usd"`
	SwapFeeBps   int      `json:"swap_fee_bps"`
}

// TokenUpdate is a token's price, market cap and liquidity in whole units (kind token_update).
type TokenUpdate struct {
	Slot          uint64   `json:"slot"`
	TxIndex       uint32   `json:"tx_index"`
	IxIndex       uint32   `json:"ix_index"`
	TSMs          int64    `json:"ts_ms"`
	Mint          string   `json:"mint"`
	Pool          string   `json:"pool"`
	ReferencePool *string  `json:"reference_pool"`
	PriceSol      *float64 `json:"price_sol"`
	PriceUSD      *float64 `json:"price_usd"`
	MarketCapSol  *float64 `json:"market_cap_sol"`
	MarketCapUSD  *float64 `json:"market_cap_usd"`
	LiquiditySol  *float64 `json:"liquidity_sol"`
	LiquidityUSD  *float64 `json:"liquidity_usd"`
}

// Candle is one OHLCV bar (kind candle). TxIndex is nil when the bar ends on a whole slot.
type Candle struct {
	Mint          string  `json:"mint"`
	Pool          *string `json:"pool"`
	TF            string  `json:"tf"`
	Quote         string  `json:"quote"`
	Closed        bool    `json:"closed"`
	Time          int64   `json:"time"`
	Open          float64 `json:"open"`
	High          float64 `json:"high"`
	Low           float64 `json:"low"`
	Close         float64 `json:"close"`
	BuyVolumeSol  int64   `json:"buy_volume_sol"`
	SellVolumeSol int64   `json:"sell_volume_sol"`
	VolumeSol     int64   `json:"volume_sol"`
	BuyVolumeUSD  int64   `json:"buy_volume_usd"`
	SellVolumeUSD int64   `json:"sell_volume_usd"`
	VolumeUSD     int64   `json:"volume_usd"`
	BaseReserve   uint64  `json:"base_reserve"`
	QuoteReserve  uint64  `json:"quote_reserve"`
	DepthSol      int64   `json:"depth_sol"`
	DepthUSD      int64   `json:"depth_usd"`
	SwapCount     uint64  `json:"swap_count"`
	Slot          uint64  `json:"slot"`
	TxIndex       *uint32 `json:"tx_index"`
}

// MintWindow is one window of a token's statistics, money in lamports and micro-USD, each
// figure nil where unmeasured.
type MintWindow struct {
	VolumeSol      *int64   `json:"volume_sol"`
	BuyVolumeSol   *int64   `json:"buy_volume_sol"`
	SellVolumeSol  *int64   `json:"sell_volume_sol"`
	NetBuySol      *int64   `json:"net_buy_sol"`
	PriceChangePct *float64 `json:"price_change_pct"`
	SwapCount      *int64   `json:"swap_count"`
	PoolSol        *int64   `json:"pool_sol"`
	BuySwapCount   *int64   `json:"buy_swap_count"`
	SellSwapCount  *int64   `json:"sell_swap_count"`
	TotalFeesSol   *int64   `json:"total_fees_sol"`
	VolumeUSD      *int64   `json:"volume_usd"`
	BuyVolumeUSD   *int64   `json:"buy_volume_usd"`
	SellVolumeUSD  *int64   `json:"sell_volume_usd"`
	NetBuyUSD      *int64   `json:"net_buy_usd"`
	PoolUSD        *int64   `json:"pool_usd"`
	TotalFeesUSD   *int64   `json:"total_fees_usd"`
}

// MintLifetime is a token's lifetime totals.
type MintLifetime struct {
	SwapCount     int64  `json:"swap_count"`
	BuySwapCount  int64  `json:"buy_swap_count"`
	SellSwapCount int64  `json:"sell_swap_count"`
	VolumeSol     int64  `json:"volume_sol"`
	VolumeUSD     int64  `json:"volume_usd"`
	FirstTradeMs  *int64 `json:"first_trade_ms"`
	LastTradeMs   *int64 `json:"last_trade_ms"`
}

// MintStats is a token's statistics by window (kind mint_stats). Stats is keyed by window:
// 1m, 5m, 30m, 1h, 6h, 12h and 24h.
type MintStats struct {
	Mint                 string                `json:"mint"`
	AsOf                 time.Time             `json:"as_of"`
	Stats                map[string]MintWindow `json:"stats"`
	TotalFeesLifetimeSol *int64                `json:"total_fees_lifetime_sol"`
	TotalFeesLifetimeUSD *int64                `json:"total_fees_lifetime_usd"`
	TotalTxCountLifetime *int64                `json:"total_tx_count_lifetime"`
	Lifetime             MintLifetime          `json:"lifetime"`
	Slot                 uint64                `json:"slot"`
	TxIndex              *uint32               `json:"tx_index"`
}

// VolumeWindow is the traded volume of one window, in lamports and micro-USD.
type VolumeWindow struct {
	VolumeSol     int64 `json:"volume_sol"`
	BuyVolumeSol  int64 `json:"buy_volume_sol"`
	SellVolumeSol int64 `json:"sell_volume_sol"`
	VolumeUSD     int64 `json:"volume_usd"`
	BuyVolumeUSD  int64 `json:"buy_volume_usd"`
	SellVolumeUSD int64 `json:"sell_volume_usd"`
	SwapCount     int64 `json:"swap_count"`
}

// PoolWindow is one window of a pool's statistics.
type PoolWindow struct {
	VolumeWindow
	PriceChangePct *float64 `json:"price_change_pct"`
	DepthSol       *int64   `json:"depth_sol"`
	DepthUSD       *int64   `json:"depth_usd"`
}

// PoolStats is a pool's statistics by window (kind pool_stats), keyed as MintStats.Stats.
type PoolStats struct {
	Pool      string                `json:"pool"`
	Mint      string                `json:"mint"`
	QuoteMint *string               `json:"quote_mint"`
	AsOf      time.Time             `json:"as_of"`
	Stats     map[string]PoolWindow `json:"stats"`
	Lifetime  VolumeWindow          `json:"lifetime"`
	Slot      uint64                `json:"slot"`
	TxIndex   *uint32               `json:"tx_index"`
}

// Volume is a token's or a pool's volume by window (kind volume): exactly one of Mint and Pool
// is set, as the room names it.
type Volume struct {
	Mint    *string                 `json:"mint"`
	Pool    *string                 `json:"pool"`
	AsOf    time.Time               `json:"as_of"`
	Windows map[string]VolumeWindow `json:"windows"`
	Slot    uint64                  `json:"slot"`
	TxIndex *uint32                 `json:"tx_index"`
}

func (*Trade) payload()       {}
func (*Leg) payload()         {}
func (*Pnl) payload()         {}
func (*Transfer) payload()    {}
func (*Liquidity) payload()   {}
func (*Safety) payload()      {}
func (*PoolCreated) payload() {}
func (*Graduation) payload()  {}
func (*Curve) payload()       {}
func (*CurveCross) payload()  {}
func (*Price) payload()       {}
func (*PoolUpdate) payload()  {}
func (*TokenUpdate) payload() {}
func (*Candle) payload()      {}
func (*MintStats) payload()   {}
func (*PoolStats) payload()   {}
func (*Volume) payload()      {}
