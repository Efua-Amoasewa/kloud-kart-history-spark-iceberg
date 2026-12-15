# Memo to Nana

**From:** Esther Efua Acquandoh
**Date:** 15 December 2026
**Subject:** What two years of promotions did, and whether you need a cluster

## What I found

**The promotions brought in real extra sales.**
* In their two hours, all 72 flash sales took more orders than the same two
  hours on ordinary days: typically about 18 times as many.
* After discounts, they brought in GH₵401.5 million more than those
  ordinary hours, for GH₵97.8 million of discount given.
* The rest of each sale day was normal: the promoted category sold 1.6% less
  outside the sale hours than on ordinary days. Sales were not simply moved
  from later in the same day.
* Both Black Fridays roughly doubled a normal day's orders.

**Marketing's claim holds on revenue. Finance's question is about profit,
which this data cannot answer** (below).

**One customer account is 35% of all promotion revenue.** It buys 20 to 200
units at a time, takes 35% of the promotion discounts (GH₵36.9 million),
and is over half the revenue of five sales. It looks like a reseller.

**The old report would have misled you three ways:**
1. It shows no website views at all for any promotion since the new
   storefront went live in July 2025.
2. It counts Black Friday 2025 twice.
3. App orders were time-stamped an hour late for 14 months, which hid about
   a fifth of those sales' orders.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One cleaned, trusted history Adwoa can query | Done: every one of the 113 million raw records accounted for | Reconciliation in the data findings |
| Every promotion against comparable ordinary days | Done: all 74 | Promotion table |
| Finance's corrections applied, before and after kept | Done: one sale (17 March 2026) corrected by GH₵347,582.51. Both versions can be shown to an auditor | Corrections log |
| Full rebuild in under 20 minutes | **Missed: 22.4 minutes** | Measurement report |
| One month redone in under 3 minutes, without touching the others | Done: about 2 minutes 15 seconds, others proven untouched | Measurement report |
| Do we need a cluster? | **No** (next section) | Decision note 1 |
| Adwoa's 90-day questions, and reasons on corrected lines | Done without rebuilding history: her typical question runs in a third of the time | Decision note 5 |

## What I recommend

1. **Don't rent a cluster, and don't buy a bigger laptop for this.** On
   today's volume, Adwoa's promotion question runs in three and a half
   minutes on her own 2 GB laptop once the report is rewritten to work
   through the history in pieces; her current report dies because it loads
   everything at once. The full history is rebuilt on one ordinary machine.
   At triple today's volume, one ordinary machine with more cores is still
   enough (decision note 1).
2. **Keep the flash sales, but ask Finance for product costs before setting
   the budget,** so the extra revenue can be turned into profit per sale.
3. **Find out who the bulk-buying account is** and whether it should get
   promotion discounts at all.
4. **Have Adwoa check the one-page trust report before sending you a
   figure.** It says whether the latest numbers are complete and which
   ones may still move.

## What I could not stand behind

* **Profit:** the data has no product costs.
* **Longer-term effects:** whether shoppers wait days for the next sale
  instead of buying now.
* **About one order line in nine** from the last days of each month was
  still unfinished when exported. Some will be cancelled or returned, so
  12 promotions' revenue may still fall slightly.
* **Lagos:** 266,000 order lines come from Lagos, though nothing I was
  given says you sell in Nigeria.
* **Other unrecorded discounts:** Finance's list names one sale. I could
  not check whether others were missed the same way.
