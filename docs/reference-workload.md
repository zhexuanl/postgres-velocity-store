# Reference workload: one assumed fraud-team client

**The platform has no fixed schema.** Every event type, field, key, condition and feature below is one plausible client's definitions, written to give design, sizing, experiments and tests something concrete. No rule of the platform may depend on any name, count or share in this file.

## 1. Status and use

- Status: **assumed baseline**, 2026-11-22, on the owner's instruction to cover card, digital banking, device intelligence, monetary and non-monetary events. It refines `research/reference-key-set.md` (same idea, now with fields, features and arithmetic).
- Nothing here is measured. Rates, shares, fan-outs and distinct-value counts are estimates unless a source tag is given. Sources are listed in section 9; "[E]" marks an estimate from general knowledge.
- Use: sizing (key reads, log records, series per key), experiment inputs, test catalogues (`definitions-*.json`), and a check that the definition model can express a real team's features.
- Replaced by: a bank's real event catalogue, a week of its traffic by event type, and a history sample to measure fan-out.

## 2. Event types

CloudEvents 1.0: `type`, `source`, `id`, `time` and free JSON `data`. Field types: s string, i int, b bool, d decimal string (money, exact, summed at scale 2), h keyed hash made at the door (string). Card numbers never appear: `card_ref` is a keyed hash and `bin` (first 8 digits) is the only declared part of the number; CVV and track data are refused. Card field names follow ISO 8583 data elements where one exists (DE3 processing code, DE4 amount, DE12 local time, DE18 merchant type, DE22 entry mode, DE39 response code, DE41 terminal, DE42 card acceptor, DE43 name/location, DE49 currency, DE90 original data) [I8583]; DE6 cardholder billing amount is general knowledge [E]. Transfer fields follow ISO 20022 elements (DbtrAcct, Cdtr, CdtrAcct, CdtrAgt, InstdAmt, Purp) [I20022].

Rates: the 10,000 a second of the case are the **decision requests** (synchronous feature reads) at peak. Feed-only events arrive at the same time and are given as their own rate. All rates are assumed [E]; the reasoning is in the last column.

| # | type | money | role | rate/s | data fields | reasoning for the rate |
|---|---|---|---|---|---|---|
| 1 | `card.ecom.auth.requested` | yes | decision | 1,800 | card_ref h, bin s, customer_id s, account_id s, processing_code s, amount d, currency s, billing_amount d, local_hour i, mcc s, merchant_id s, merchant_country s, card_country s, eci s, wallet_type s, device_id s, ip s, ip_country s, ip_asn s, email_hash h, device_emulator b, device_remote_access b, ip_proxy b | online share of card spend rising; close to in-store |
| 2 | `card.pos.auth.requested` | yes | decision | 1,900 | card_ref h, bin s, customer_id s, account_id s, processing_code s, amount d, currency s, billing_amount d, local_hour i, mcc s, merchant_id s, merchant_country s, terminal_id s, pos_entry_mode s, pin_verified b, card_country s, wallet_type s | largest card channel by count |
| 3 | `card.atm.auth.requested` | yes | decision | 250 | card_ref h, bin s, customer_id s, account_id s, processing_code s, amount d, currency s, billing_amount d, local_hour i, terminal_id s, terminal_country s, pin_result s, card_country s | cash use is a small share of card use |
| 4 | `card.auth.completed` | yes | feed (outcome of 1-3) | 3,950 | card_ref h, bin s, customer_id s, account_id s, channel s, approved b, response_code s, billing_amount d, local_hour i, mcc s, merchant_id s, merchant_country s, terminal_id s, device_id s, ip s, ip_country s, card_country s, attempt_id s | one per attempt: 1,900 + 1,800 + 250 |
| 5 | `card.refund.posted` | yes | feed | 80 | card_ref h, customer_id s, account_id s, kind s (refund, reversal), billing_amount d (negative), merchant_id s, mcc s, original_data s | about 2% of card attempts |
| 6 | `card.activity.changed` | no | feed | 20 | card_ref h, customer_id s, account_id s, action s (activation, pin_change, block, unblock, reissue), channel s, device_id s, ip s, success b | rare servicing |
| 7 | `card.wallet.provision.requested` | no | decision | 100 | card_ref h, bin s, customer_id s, account_id s, wallet_type s, device_id s, wallet_device_score i, wallet_account_score i, ip s, ip_country s | issuer decides each token request [E] |
| 8 | `card.sca.completed` | no | feed | 180 | card_ref h, customer_id s, merchant_id s, method s, result s (frictionless, passed, failed, abandoned), billing_amount d, device_id s, ip s | about 10% of online attempts challenged |
| 9 | `digital.login.requested` | no | decision | 4,200 | customer_id s, username_hash h, device_id s, ip s, ip_country s, ip_asn s, channel s, auth_method s, local_hour i, app_version s, device_emulator b, device_rooted b, device_remote_access b, ip_proxy b, ip_tor b | most frequent customer action; see note |
| 10 | `digital.login.completed` | no | feed (outcome of 9) | 4,200 | customer_id s, username_hash h, device_id s, ip s, ip_country s, ip_asn s, success b, failure_reason s, local_hour i | one per attempt |
| 11 | `digital.credential.reset.requested` | no | decision | 150 | customer_id s, reset_kind s, recovery_channel s, contact_hash h, device_id s, ip s, ip_country s, ip_asn s, device_emulator b, device_remote_access b | rare, high risk |
| 12 | `digital.profile.changed` | no | decision | 200 | customer_id s, action s (device_bind, phone_change, email_change, address_change, limit_change), new_contact_hash h, old_limit d, new_limit d, device_id s, ip s, ip_country s, sca_passed b, device_remote_access b | device binding, contact and limit changes in one type |
| 13 | `digital.beneficiary.added` | no | feed | 50 | customer_id s, account_id s, beneficiary_ref h, beneficiary_bank s, beneficiary_name_match s, device_id s, ip s, channel s | most payments go to known payees |
| 14 | `digital.otp.completed` | no | feed | 800 | customer_id s, purpose s, stage s (sent, verified, failed, expired), delivery s, contact_hash h, device_id s, ip s, attempt_no i | 400 codes a second, two stages each |
| 15 | `payment.order.requested` | yes | decision | 1,400 | customer_id s, account_id s, order_type s (own, third_party, instant, bill, topup), amount d, currency s, beneficiary_ref h, beneficiary_bank s, beneficiary_country s, purpose s, beneficiary_name_match s, device_id s, ip s, ip_country s, ip_asn s, channel s, local_hour i, device_remote_access b, device_emulator b | transfers, bill payments and top-ups in one type |
| 16 | `payment.order.completed` | yes | feed (outcome of 15) | 1,400 | customer_id s, account_id s, order_type s, amount d, currency s, beneficiary_ref h, beneficiary_bank s, status s, reason_code s, device_id s, attempt_id s | one per order |
| 17 | `payment.credit.received` | yes | feed | 1,000 | account_id s, customer_id s, amount d, currency s, payer_ref h, payer_bank s, order_type s, purpose s | inbound credits, for pass-through (mule) checks |
| 18 | `device.session.assessed` | no | feed | 4,500 | device_id s, customer_id s, session_id s, ip s, ip_country s, ip_asn s, platform s, emulator b, rooted b, hooking b, remote_access b, vpn b, proxy b, tor b, tampered b, factory_reset_recent b, location_spoofed b, risk_score i | one per app or web session |

Totals: 8 decision types (10,000/s), 10 feed-only types (16,180/s), 26,180 events/s. Monetary 8 types and 11,780/s; non-monetary 10 types and 14,400/s (55%).

Notes:
- Outcome events (4, 10, 16) are separate from attempts and carry the attempt's key fields, because the platform does not join an outcome to its attempt; features count outcomes and the decision reads them with the current attempt excluded. This follows the write-after-decision pattern in [AL] (P1: accumulate only after success, add the current amount in a derived variable).
- Device intelligence arrives two ways: as fields on the events above (device_id, ip, ip_country, ip_asn, risk flags), put there by the bank's channel before sending, and as its own event (18) per session. The flag names follow a device-intelligence vendor's signal list (VPN, proxy, Tor via IP blocklist, emulator, rooted or jailbroken, Frida hooking, tampering, factory reset, location spoofing) [FP]; remote access is not in that list [E]. The platform does not derive a device id from an SDK token, unlike [AL] (设备ID from deviceToken), so `device_id` must arrive ready-made.
- Login rate: one source reports about 18 mobile logins a month per user (old figure, via an aggregator); another gives 48 payments a month per consumer across all methods and all providers [TRAF]. Neither measures one bank's mix, so 4,200 logins against 5,350 monetary decisions is an estimate.
- `customer_id` on a login is resolved from the username at the door; an unknown username has none and keys only by `username_hash`, device and IP.

## 3. Entities

Base entities. The 10^8 figure for actors and instruments is the case requirement; the others are estimates [E].

| entity | key parts | distinct values | source |
|---|---|---|---|
| card | card_ref s | 10^8 | case |
| customer | customer_id s | 10^8 | case |
| account | account_id s | 10^8 | case |
| device | device_id s | 10^8 | case |
| ip | ip s | 10^8 seen a year | case; IPv4 alone has 4.3 x 10^9 |
| contact | contact_hash s (email or phone) | 10^8 | case |
| beneficiary | beneficiary_ref s | 10^8 | case |
| merchant | merchant_id s | 10^7 seen by one bank's cards | [E] |
| terminal | terminal_id s | 10^7 | [E] |

Small dimensions, used only as a second key part, never alone: mcc (about 10^3 codes) [E], country (about 250, ISO 3166), bin (the bank's own ranges, 10 to 500) [E], ip_asn (about 10^5 networks) [E], beneficiary_bank (10^3 to 10^4) [E].

Combinations (22). Fan-out is how many values of the other part one value of a part collects; all fan-outs are estimates [E], except that card testing concentrating on one BIN at one merchant is from [V]. Carrier is the part that would naturally hold the combination: an actor (card, customer, account) when present, else device before IP before a counterparty; a small dimension never carries (rule from `reference-key-set.md`).

| combination | carrier | from first part: ordinary / extreme | from second part: ordinary / extreme | distinct pairs a year |
|---|---|---|---|---|
| card x merchant | card | 20-50 merchants a year / 100 in a day (stolen card) | 10^3-10^6 cards / 10^7 (marketplace) | 3 x 10^9 |
| card x mcc | card | 10-20 / 50 | 10^5-10^7 | 10^9 |
| card x merchant_country | card | 1-3 / 20 in a day | millions | 2 x 10^8 |
| card x device | card | 1-3 / tens | 1-2 cards / thousands (fraud farm) | 2 x 10^8 |
| card x ip | card | 5-30 a month / hundreds | 1-5 / 10^5 (carrier NAT) | 2 x 10^9 |
| card x terminal | card | 5-20 ATMs a year / tens in a day | 10^3-10^4 cards / hundreds an hour (cash-out) | 10^9 |
| customer x merchant | customer | 30-100 / hundreds | 10^3-10^6 / 10^7 | 5 x 10^9 |
| customer x device | customer | 1-3 / 10+ | 1-2 / thousands | 2 x 10^8 |
| customer x ip | customer | 10-50 a month / hundreds | 1-5 / 10^6 (carrier NAT) | 3 x 10^9 |
| customer x ip_country | customer | 1-2 / 10 | 10^7 | 2 x 10^8 |
| customer x ip_asn | customer | 2-5 / 20 | 10^6 | 4 x 10^8 |
| customer x beneficiary | customer | 5-30 / hundreds (business) | 1-10 / 10^6 (biller, tax office) | 10^9 |
| customer x beneficiary_bank | customer | 2-10 / 50 | millions | 5 x 10^8 |
| account x beneficiary | account | as customer x beneficiary | as customer x beneficiary | 10^9 |
| device x merchant | device | 5-30 / hundreds | 10^4-10^7 | 2 x 10^9 |
| device x ip | device | 10-100 a month / thousands | 1-10 / 10^5 | 5 x 10^9 |
| device x beneficiary | device | 5-30 / hundreds | 1-10 / 10^5 | 10^9 |
| ip x merchant | ip | tens / thousands | 10^5-10^7 | 5 x 10^9 |
| ip x beneficiary | ip | few / thousands | few / 10^5 | 10^9 |
| merchant x bin | merchant | 10-500 (bank's own ranges) | 10^5-10^6 | 10^9 |
| merchant x ip_country | merchant | 1-50 / 200 | 10^5-10^6 | 10^8 |
| terminal x bin | terminal | tens / all of the bank's ranges | 10^5 | 10^8 |

The bound on sub-keys per carrier is reached in two different ways: an actor under attack (minutes, the moment features matter) and a shared IP, biller or fraud-farm device (permanently).

## 4. Keys per decision event

Busiest, `card.ecom.auth.requested`: 20 keys in 7 groups (7 base keys, 13 combinations).

| group (carrier) | keys | count |
|---|---|---|
| card | card, card x merchant, card x mcc, card x merchant_country, card x device, card x ip | 6 |
| customer | customer, customer x merchant, customer x device, customer x ip, customer x ip_country | 5 |
| account | account | 1 |
| device | device, device x merchant | 2 |
| ip | ip, ip x merchant | 2 |
| merchant | merchant, merchant x bin, merchant x ip_country | 3 |
| contact | contact (email_hash) | 1 |

Other decision events. Keys for 9 and 15 are written out in section 5; the rest are estimates [E] whose features are not written out.

| decision event | keys | count | groups |
|---|---|---|---|
| card.pos.auth.requested | card, card x merchant, card x mcc, card x merchant_country / customer, customer x merchant / account / merchant, merchant x bin / terminal | 10 | 5 |
| card.atm.auth.requested | card, card x terminal, card x merchant_country (terminal country) / customer / account / terminal, terminal x bin | 7 | 4 |
| payment.order.requested | customer, customer x beneficiary, customer x device, customer x ip, customer x ip_country, customer x beneficiary_bank / account, account x beneficiary / beneficiary / device, device x beneficiary / ip, ip x beneficiary | 13 | 5 |
| digital.login.requested | customer, customer x device, customer x ip, customer x ip_country, customer x ip_asn / device, device x ip / ip | 8 | 3 |
| digital.profile.changed | customer, customer x device, customer x ip_country / device / ip / contact | 6 | 4 |
| digital.credential.reset.requested | customer, customer x device, customer x ip_country / device / ip / contact | 6 | 4 |
| card.wallet.provision.requested | card, card x device / customer, customer x device / device / ip | 6 | 4 |

## 5. Features

Notation. Windows: `1m 10m 1h 24h 7d 30d 90d 365d` are sliding (LAST); `TMi PMi TH PH TD PD TM PM` are this and previous minute, hour, day, month. Cur: Y = current event included, N = excluded; the platform allows Y only when a source type is the request's own type, so outcome-fed and cross-fed series are always N. Money is `billing_amount` (account currency) at scale 2. Feeds: ATT = event types 1-3; OUT = 4; REF = 5; CACT = 6; WAL = 7; SCA = 8; LREQ = 9; LOUT = 10; RST = 11; PRF = 12; BEN = 13; OTP = 14; ORD = 15; ORDC = 16; CRD = 17; DSA = 18. "Fraud codes" = response codes 14, 54, 55, 59, 82, N7, which [V] names as indicative of fraud; scheme-specific. "High-risk MCC" = 4829, 6051, 6540, 7995 (money transfer, quasi-cash, stored value, betting) [E]. Distinct counts: exact where the carrier's ordinary fan-out is small and rules threshold at small values (merchants per card); approximate where fan-out is unbounded under attack (cards per device, IP or merchant), relying on the approximate kind being exact below its exact range (`claude/tile-architecture.md`, flag `approximate`).

### 5.1 Online card authorisation (`card.ecom.auth.requested`): 139 aggregated features, 80 series, 14 derivations

Card, one row per series.

| key | value | op | windows | condition | cur | fed by | n |
|---|---|---|---|---|---|---|---|
| card | - | count | 1m 10m 1h 24h 30d | - | Y | ATT | 5 |
| card | - | count | 10m 1h 24h 7d | not approved | N | OUT | 4 |
| card | - | count | 1h 24h | fraud codes | N | OUT | 2 |
| card | billing_amount | sum | 1h 24h 7d 30d TD TM PM | approved | N | OUT | 7 |
| card | - | count | 24h 7d 30d 365d | approved | N | OUT | 4 |
| card | billing_amount | average | 30d 90d | approved | N | OUT | 2 |
| card | billing_amount | max | 90d | approved | N | OUT | 1 |
| card | billing_amount | variance | 90d | approved | N | OUT | 1 |
| card | - | count | 24h 30d | merchant_country != card_country | Y | ATT | 2 |
| card | - | count | 1h 24h | billing_amount < 2.00 (testing) | Y | ATT | 2 |
| card | - | count | 24h | billing_amount >= 500.00 | Y | ATT | 1 |
| card | - | count | 30d | local_hour < 6 (night) | Y | ATT | 1 |
| card | billing_amount | sum | 24h 30d | approved and high-risk MCC | N | OUT | 2 |
| card | merchant_id | unique, exact | 1h 24h 30d | - | Y | ATT | 3 |
| card | merchant_country | unique, exact | 24h 30d | - | Y | ATT | 2 |
| card | mcc | unique, exact | 24h | - | Y | ATT | 1 |
| card | - | count | 30d | - | N | REF | 1 |
| card | billing_amount (negative) | sum | 30d | - | N | REF | 1 |
| card | - | count | 1h 24h | result failed or abandoned | N | SCA | 2 |
| card | - | count | 7d 30d | action activation, pin_change, reissue | N | CACT | 2 |
| card | - | count | 7d | - | N | WAL | 1 |

Other keys, one row per key (series separated by ";").

| key | series: value op [windows] condition cur feed | n | series |
|---|---|---|---|
| customer | count [1h 24h] Y ATT; sum amount [24h 30d] approved N OUT; card_ref unique exact [24h 30d] Y ATT; count [1h 24h] not success N LOUT; count [24h 7d 30d] phone, email or address change N PRF; count [24h 7d] N RST; count [7d] device_bind N PRF; count [24h] not approved N OUT | 15 | 8 |
| account | sum amount [TD PD TM PM] approved N OUT; sum negative amount [30d] N REF; count [24h] Y ATT | 6 | 3 |
| device | card_ref unique approx [1h 24h 30d] Y ATT; customer_id unique approx [24h 30d] Y ATT; count [10m 1h] Y ATT; count [1h 24h] not approved N OUT; count [7d] emulator, rooted, hooking, remote_access or tampered N DSA; ip unique approx [24h] N DSA; ip_country unique exact [24h] N DSA | 12 | 7 |
| ip | card_ref unique approx [1h 24h] Y ATT; customer_id unique approx [24h] Y ATT; count [1m 1h] Y ATT; count [1h 24h] not approved N OUT; count [1h] not success N LOUT | 8 | 5 |
| merchant | count [1m 1h 24h 30d TH PH] Y ATT; count [1h TMi PMi] not approved N OUT; count [1h] amount < 2.00 Y ATT; card_ref unique approx [1h 24h] Y ATT; count [30d 365d] approved (new or dormant merchant) N OUT | 14 | 5 |
| contact | card_ref unique exact [24h 30d] Y ATT; count [1h] Y ATT; customer_id unique exact [30d] email_change, keyed by new_contact_hash N PRF | 4 | 3 |
| card x merchant | count [10m 24h] Y ATT; count [365d] approved N OUT; sum amount [30d] approved N OUT; count [1h] not approved N OUT | 5 | 4 |
| card x mcc | count [90d] approved N OUT; sum amount [30d] approved N OUT | 2 | 2 |
| card x merchant_country | count [365d] approved N OUT; count [24h] Y ATT | 2 | 2 |
| card x device | count [365d] approved N OUT; count [1h] Y ATT | 2 | 2 |
| card x ip | count [1h] Y ATT; count [90d] approved N OUT | 2 | 2 |
| customer x merchant | count [365d] approved N OUT; sum amount [90d] approved N OUT | 2 | 2 |
| customer x device | count [90d] success N LOUT; count [365d] approved N OUT | 2 | 2 |
| customer x ip | count [30d] success N LOUT; count [24h] Y ATT | 2 | 2 |
| customer x ip_country | count [365d] success N LOUT; count [365d] approved N OUT | 2 | 2 |
| device x merchant | count [1h] Y ATT; card_ref unique approx [24h] Y ATT | 2 | 2 |
| ip x merchant | count [10m] Y ATT; count [1h] not approved N OUT | 2 | 2 |
| merchant x bin | count [1m 10m 1h] Y ATT; count [10m 1h] not approved N OUT; count [1h] fraud codes N OUT | 6 | 3 |
| merchant x ip_country | count [1h 30d] Y ATT | 2 | 1 |

Counts: base keys 47 (card) + 15 + 6 + 12 + 8 + 14 + 4 = 106 features, 21 + 8 + 3 + 7 + 5 + 5 + 3 = 52 series; combinations 33 features, 28 series; total 139 features, 80 series.

Join-level derivations (missing default -1 for ratios, false for flags; a zero denominator gives the default):

| name | expression, in words |
|---|---|
| amt_to_avg_90d | billing_amount / card average 90d |
| amt_dev2_90d | (billing_amount - card average 90d)^2 / card variance 90d (squared z-score, no square root needed) |
| spend_today_incl | card sum TD + billing_amount (the [AL] P1 pattern) |
| decline_ratio_24h | card declines 24h / card attempts 24h |
| new_merchant | card x merchant approved 365d == 0 |
| new_country | card x merchant_country approved 365d == 0 |
| new_device | card x device approved 365d == 0 and customer x device logins 90d == 0 |
| night_share_30d | card night attempts 30d / card attempts 30d |
| merchant_hour_jump | merchant attempts TH / merchant attempts PH |
| merchant_ipcountry_share | merchant x ip_country 30d / merchant attempts 30d |
| takeover_then_spend | (customer contact changes 24h + resets 24h) > 0 and card attempts 1h >= 3 |
| account_month_ratio | account sum TM / account sum PM |
| refund_ratio_30d | card refunds 30d / card approved 30d |
| bin_decline_ratio_10m | merchant x bin declines 10m / merchant x bin attempts 10m |

Grounding of the families: per-card, per-customer, per-email and per-IP counts of authorised, declined and total charges, distinct cards per customer, email and IP, refund counts per card, hourly to yearly windows [ST]; velocity on the same BIN and merchant, cross-border and card-not-present activity, low and identical amounts, new or dormant merchants, fraud response codes, unfinished step-up authentication [V]; event-count breakdowns by card present, cross-border, declined and transaction type over 5 to 270 days [PAT]; account-level calendar sums against a limit [AL].

### 5.2 Third-party transfer (`payment.order.requested`): 49 features, 33 series, 8 derivations

| key | series: value op [windows] condition cur feed | n | series |
|---|---|---|---|
| customer | count [10m 1h 24h] Y ORD; sum amount [24h 30d TD TM] completed N ORDC; average amount [90d] completed N ORDC; variance amount [90d] completed N ORDC; count [24h 7d] N BEN; count [24h 7d] N RST; count [24h 7d] contact change N PRF; count [7d] limit_change and new_limit > old_limit N PRF; count [7d] device_bind N PRF; count [1h 24h] not success N LOUT; count [1h] stage failed N OTP; beneficiary_ref unique exact [24h 30d] Y ORD; count [24h] instant and amount >= 1000.00 Y ORD | 23 | 13 |
| customer x beneficiary | count [365d] completed N ORDC; sum amount [365d] completed N ORDC; count [24h] N BEN | 3 | 3 |
| customer x device | count [90d] success N LOUT | 1 | 1 |
| customer x ip | count [30d] success N LOUT | 1 | 1 |
| customer x ip_country | count [365d] success N LOUT | 1 | 1 |
| customer x beneficiary_bank | count [365d] completed N ORDC | 1 | 1 |
| account | sum amount [TD TM] completed N ORDC; count [24h] Y ORD; sum amount [24h 7d] N CRD | 5 | 3 |
| account x beneficiary | count [365d] completed N ORDC | 1 | 1 |
| beneficiary | customer_id unique approx [24h 7d 30d] Y ORD; count [1h] Y ORD; sum amount [24h] completed N ORDC | 5 | 3 |
| device | customer_id unique approx [24h 30d] success N LOUT; count [7d] flagged N DSA | 3 | 2 |
| device x beneficiary | count [24h] Y ORD | 1 | 1 |
| ip | customer_id unique approx [1h 24h] success N LOUT; count [1h] not success N LOUT | 3 | 2 |
| ip x beneficiary | count [24h] Y ORD | 1 | 1 |

Derivations: amt_to_avg_90d; amt_dev2_90d; spend_today_incl (customer TD + amount); new_beneficiary (customer x beneficiary completed 365d == 0); fresh_beneficiary (customer x beneficiary added 24h > 0); takeover_chain (resets 24h + contact changes 24h + device binds 7d > 0, and new_beneficiary, and customer x device logins 90d == 0); mule_inbound (beneficiary distinct payers 24h); pass_through (account sum TD / account inbound 24h). Grounding: first-time or newly added payee receiving a large amount, a reset followed by a new device, contact change and new payee [ATO]; manipulation of the payer as a reported fraud type for credit transfers [EBA].

### 5.3 Log-in (`digital.login.requested`): 44 features, 24 series, 6 derivations

| key | series: value op [windows] condition cur feed | n | series |
|---|---|---|---|
| customer | count [1m 10m 1h 24h 30d] Y LREQ; count [10m 1h 24h 7d] not success N LOUT; count [24h 30d] success N LOUT; device_id unique exact [24h 30d] Y LREQ; ip unique exact [1h 24h] Y LREQ; ip_country unique exact [24h 30d] Y LREQ; count [24h 7d] N RST; count [7d] contact change N PRF; count [1h] stage failed N OTP; count [30d] local_hour < 6 Y LREQ | 22 | 10 |
| customer x device | count [90d 365d] success N LOUT; count [24h] not success N LOUT | 3 | 2 |
| customer x ip | count [30d] success N LOUT | 1 | 1 |
| customer x ip_country | count [365d] success N LOUT | 1 | 1 |
| customer x ip_asn | count [90d] success N LOUT | 1 | 1 |
| device | customer_id unique approx [1h 24h 30d] Y LREQ; count [1h 24h] not success N LOUT; count [7d] flagged N DSA; ip unique approx [24h] N DSA | 7 | 4 |
| device x ip | count [1h] Y LREQ | 1 | 1 |
| ip | count [1m 1h] Y LREQ; count [1m 1h 24h] not success N LOUT; customer_id unique approx [1h 24h] Y LREQ; device_id unique approx [24h] Y LREQ | 8 | 4 |

Derivations: fail_ratio_1h; new_device (customer x device success 365d == 0); new_country; new_network (customer x ip_asn 90d == 0); shared_device (device distinct customers 24h >= 3); stuffing_ip (ip failures 1h / ip attempts 1h). Grounding: login failure reason as an event field [SIFT]; many IPs, countries or linked identities per device in a short period [FP]; accounts per device and per IP in a window [AL] (S1, P4).

## 6. What the baseline implies

Per written-out decision event (from section 5; "base" = single-part keys):

| quantity | ecom auth | transfer | log-in |
|---|---|---|---|
| keys / groups | 20 / 7 | 13 / 5 | 8 / 3 |
| aggregated features (+ derivations) | 139 (+14) | 49 (+8) | 44 (+6) |
| features per key | 139/20 = 6.95 | 49/13 = 3.77 | 44/8 = 5.5 |
| series | 80 | 33 | 24 |
| series per key | 80/20 = 4.0 | 33/13 = 2.54 | 24/8 = 3.0 |
| series per base key / per combination | 52/7 = 7.4 / 28/13 = 2.2 | 23/5 = 4.6 / 10/8 = 1.25 | 18/3 = 6.0 / 6/5 = 1.2 |
| heaviest key | card: 21 series, 47 features | customer: 13, 23 | customer: 10, 22 |
| distinct-count share, series (features) | 14/80 = 17.5% (24/139 = 17.3%); 7 exact, 7 approx | 4/33 = 12.1% (9/49 = 18.4%) | 7/24 = 29.2% (13/44 = 29.5%) |
| windows on base keys, shortest - longest | 1m - 365d | 10m - 90d | 1m - 30d |
| windows on combinations | 1m - 365d | 24h - 365d | 1h - 365d |

**Conditions: not every event is aggregated.** A record goes to a key only if at least one series on that key accepts the event (its source `wheres` and the aggregation's `where` all hold; Alibaba's 变量前置计算逻辑 [AL] A5). Selectivities, all **assumed**, none from a source:

| condition | share | condition | share |
|---|---|---|---|
| card outcome declined (d) | 0.10 | card outcome with fraud code (f) | 0.02 |
| attempt cross-border (x) | 0.10 | attempt amount < 2.00 (l) | 0.03 |
| attempt amount >= 500.00 (h) | 0.03 | attempt at night (n) | 0.05 |
| approved at high-risk MCC (r) | 0.02 | strong authentication failed or abandoned (a) | 0.15 |
| log-in failed (lf) | 0.10 | order not completed (rj) | 0.03 |
| order instant and >= 1,000.00 (i) | 0.03 | OTP event at stage failed (o) | 0.10 |
| device session flagged (g) | 0.02 | profile action mix: contact 0.30, device bind 0.40, limit raise 0.24, email change 0.10 | fixed |
| card activity: activation, PIN change or reissue | 0.60, fixed | key fields present on the event | 1.0 (not modelled) |

Probability that a written key accepts the event (keys not named: 1, because each carries an unconditional count or distinct count):
- Every attempt key of types 1, 2, 3, 9, 15, 11, 7 (all carry an unconditional attempt count or distinct count): 1.
- `card.auth.completed`, online: account, card x mcc, card x merchant_country, card x device, card x ip, customer x merchant, customer x device, customer x ip_country 1 - d = 0.90 (approved only); device, ip, ip x merchant, merchant x bin d = 0.10 (declined only). Sum 12 - 4d = 11.6 of 16. In store: account, card x mcc, card x merchant_country, customer x merchant 0.90; merchant x bin, terminal 0.10; sum 8 - 2d = 7.8 of 10. Cash machine: account, card x terminal, card x merchant_country 0.90; terminal 0.10; sum 5 - 2d = 4.8 of 6.
- `digital.login.completed`: customer x ip, customer x ip_country, customer x ip_asn 1 - lf = 0.90 (success only); sum 7 - 3lf = 6.7 of 7.
- `payment.order.completed`: all six keys 1 - rj = 0.97 (completed only); sum 5.82.
- `digital.profile.changed`: customer 0.30 + 0.40 + 0.24 = 0.94; contact 0.10 (email change); device and ip 1 [E]; sum 3.04 of 4.
- `digital.otp.completed` customer 0.10; `card.sca.completed` card 0.15; `card.activity.changed` card 0.60.

**Do decision events write?** [AL] documents both patterns: the transaction page (P1) writes the velocity variable only from a separate success event called after confirmation and adds the current amount in a custom variable; the device batch-registration and large-trade pages (S1, P2) write from the very event that is decided. In this baseline every decision type writes: card attempts (types 1-3: attempt counts, testing bands, distinct merchants, all with the current event included), log-in (attempt counts, distinct devices and IPs), payment order (order counts, distinct beneficiaries), and profile change, credential reset and wallet provisioning, which have no outcome event, so the request is their only record. If attempts wrote nothing, key records would fall by a further 70,408 (47%), at the cost of every include-current feature (allowed only for the request's own type) and of attempt counts that see card testing before the outcome arrives [V].

Weighted by the event mix. R = rate (assumed), K = keys read, G = groups read, W = keys written (expected number with an accepted series in brackets). Each "old -> new" pair is: every key, group or series the type feeds -> only those that accept.

| event | R/s | K | R x K | G | R x G | W | key records | group records | series contributions |
|---|---|---|---|---|---|---|---|---|---|
| ecom auth | 1,800 | 20 | 36,000 | 7 | 12,600 | 16 (16) | 28,800 -> 28,800 | 12,600 -> 12,600 | 57,600 -> 49,032 |
| pos auth | 1,900 | 10 | 19,000 | 5 | 9,500 | 8 (8) | 15,200 -> 15,200 | 9,500 -> 9,500 | 34,200 -> 25,156 |
| atm auth | 250 | 7 | 1,750 | 4 | 1,000 | 6 (6) | 1,500 -> 1,500 | 1,000 -> 1,000 | 3,500 -> 2,553 |
| log-in | 4,200 | 8 | 33,600 | 3 | 12,600 | 4 (4) | 16,800 -> 16,800 | 12,600 -> 12,600 | 42,000 -> 38,010 |
| payment order | 1,400 | 13 | 18,200 | 5 | 7,000 | 5 (5) | 7,000 -> 7,000 | 7,000 -> 7,000 | 11,200 -> 9,842 |
| profile change | 200 | 6 | 1,200 | 4 | 800 | 4 (3.04) | 800 -> 608 | 800 -> 608 | 1,200 -> 608 |
| credential reset | 150 | 6 | 900 | 4 | 600 | 2 (2) | 300 -> 300 | 300 -> 300 | 300 -> 300 |
| wallet provisioning | 100 | 6 | 600 | 4 | 400 | 2 (2) | 200 -> 200 | 200 -> 200 | 200 -> 200 |
| **decisions** | **10,000** | | **111,250** | | **44,500** | | **70,600 -> 70,408** | **44,000 -> 43,808** | **150,200 -> 125,701** |
| auth completed, online | 1,800 | | | | | 16 (11.6) | 28,800 -> 20,880 | 10,800 -> 7,380 | 54,000 -> 32,328 |
| auth completed, in store | 1,900 | | | | | 10 (7.8) | 19,000 -> 14,820 | 9,500 -> 7,600 | 45,600 -> 26,904 |
| auth completed, cash machine | 250 | | | | | 6 (4.8) | 1,500 -> 1,200 | 1,000 -> 750 | 3,500 -> 2,110 |
| digital.login.completed | 4,200 | | | | | 7 (6.7) | 29,400 -> 28,140 | 12,600 -> 12,600 | 46,200 -> 28,140 |
| payment.order.completed | 1,400 | | | | | 6 (5.82) | 8,400 -> 8,148 | 4,200 -> 4,074 | 12,600 -> 12,222 |
| device.session.assessed | 4,500 | | | | | 1 (1) | 4,500 -> 4,500 | 4,500 -> 4,500 | 13,500 -> 9,090 |
| payment.credit.received | 1,000 | | | | | 1 (1) | 1,000 -> 1,000 | 1,000 -> 1,000 | 1,000 -> 1,000 |
| digital.otp.completed | 800 | | | | | 1 (0.1) | 800 -> 80 | 800 -> 80 | 800 -> 80 |
| sca, refund, beneficiary added, card activity | 180, 80, 50, 20 | | | | | 1, 2, 2, 1 | 460 -> 299 | 410 -> 249 | 540 -> 379 |
| **feed-only** | **16,180** | | | | | | **93,860 -> 79,067** | **44,810 -> 38,233** | **177,740 -> 112,253** |
| **all** | **26,180** | | **111,250** | | **44,500** | | **164,460 -> 149,475** | **88,810 -> 82,041** | **327,940 -> 237,954** |

Series per event behind the last column (expected accepted, from the section 5 conditions): online attempt 27 + x + 2l + h + n = 27.24 of 32; in-store attempt 13.24 of 18; cash-machine attempt 10.21 of 14; log-in attempt 9 + n = 9.05 of 10; order 7 + i = 7.03 of 8; online outcome 19 - 11d + 2f + r = 17.96 of 30; in-store outcome 15 - 9d + 2f + r = 14.16 of 24; cash-machine outcome 9 - 6d + f + r = 8.44 of 14; log-in outcome 7 - 3lf = 6.7 of 11; order outcome 9(1 - rj) = 8.73 of 9; device session 2 + g = 2.02 of 3.

Results:
- Events: 26,180 a second, 10,000 decision requests (38%) and 16,180 feed-only.
- Key reads: 111,250 a second, 11.1 keys per request on average, 56% of the 200,000 (= 10,000 x 20) the design sizes on. Read by group: 44,500, 4.45 per request. Conditions do not change reads: a decision request reads every key its join asks for.
- Key records: 164,460 -> 149,475 a second (5.7 per event): 9.1% of key writes carry no accepted series. Group records: 88,810 -> 82,041 (-7.6%). Series contributions: 327,940 -> 237,954 (-27.4%). Key writes barely fall because almost every key also carries an unconditional count or distinct count; what drops are outcome-only combinations (approved only, declined only) and condition-only feeds (OTP and strong-authentication failures).
- Every independent selectivity halved / doubled (mix shares held fixed): key records 150,750 / 146,920 (+0.9% / -1.7%); groups 81,960 / 82,200; series 239,880 / 234,100 (+0.8% / -1.6%). Halving raises key writes because a lower decline share moves weight to approved-only series, which sit on more keys. The most sensitive selectivities are the decline share d (each +0.10: -1,150 key records and -3,840 series a second, from 1,800 x 4 + 1,900 x 2 + 250 x 2 keys and 1,800 x 11 + 1,900 x 9 + 250 x 6 series per unit) and the log-in failure share lf (each +0.10: -1,260 key records and -1,260 series).
- Decision events write 70,408 key records (47%), feed-only events 79,067 (53%).
- Outcome events (completed authorisations, log-ins, orders) write 20,880 + 14,820 + 1,200 + 28,140 + 8,148 = 73,188 records, 49% of all.
- Series per key are far from even: base keys carry 4.6 to 7.4 series, combinations 1.2 to 2.2, and the card key 21. The design's sizing uses 5 to 10 series per key (`claude/tile-architecture.md`, size section); the card key exceeds that by 2x.
- Nine combination keys carry a 365-day window (card x merchant, card x merchant_country, card x device, customer x merchant, customer x device, customer x ip_country, customer x beneficiary, customer x beneficiary_bank, account x beneficiary). Every one is a "seen before?" test written as a count because first-seen is not an operation. Each such key lives for a year at 10^8 to 5 x 10^9 pairs.
- Distinct counts are 12 to 29% of series; log-in is the most distinct-heavy, mostly on device and IP where approximate is the only safe kind.

Most sensitive to:
1. **Outcomes as separate events, and whether attempts write** (writes): outcome events write 73,188 key records (49%), attempts 70,408 (47%); dropping either halves the record rate.
2. **The online card share against log-in** (reads): each 1,000/s moved from log-in (8 keys) to online card (20 keys) adds 12,000 key reads, +11%.
3. **Series and windows on the card key and on combinations** (bytes per key): 21 series on card, and the 365-day counts on combinations that a first-seen operation would replace.
4. **Per-series conditions** (writes): they remove 9% of key records and 27% of series contributions, but the assumed selectivities move the result by under 2% when halved or doubled. What matters is which keys carry an unconditional series, not the selectivity values.
Also material: whether device and IP keys are shared across channels (assumed: one `device_id` namespace in app, web and card checkout, so log-ins feed card features); and the approximate-distinct choice on device, IP, merchant and beneficiary.

## 7. Wanted, not expressible today

Ranked by how often fraud teams use them: an estimate, weighted by how many sources in [AS] section 5 offer each, and by their presence in [ST] and [V].

| rank | feature a team asks for | operation needed | note |
|---|---|---|---|
| 1 | time since the card, device, email or beneficiary was first seen; days since last password reset; account or card age | first-seen and last-seen time per key, lifetime | [ST] has seconds_since_*_first_seen; partial workaround: max or min of an epoch field placed in `data`, bounded by 365 days |
| 2 | previous amount, merchant, country or IP of the card; last log-in IP | last value, last k values | 5 sources in [AS] |
| 3 | impossible travel: distance and speed since the last card-present or log-in location | last value of (lat, lon, time) plus a geo-distance function in derivations | needs rank 2 first |
| 4 | ordered chains: reset, then new device, then new payee, then transfer within an hour | sequence within a window | counts in one 24h window lose the order [ATO] |
| 5 | the card's usual IPs or merchant; share of its most frequent value | top-k by frequency, top-1 ratio | Stripe's Radar guide keeps a card's two most frequent IP addresses (as reported in `research/scout-multikey-en.md`) |
| 6 | median or 95th percentile of amount, robust against one outlier | percentile sketch | 4 sources in [AS] |
| 7 | identical or similar amounts across attempts [V]; same value as the current event | a condition comparing a stored event with the request's field | expressible only as an extra combination key (card x amount), at one more key per request |
| 8 | average of the last 5 transactions | window of the last N events | 5 sources in [AS] |
| 9 | baseline that ends before the burst (30 days ending yesterday) | lagged window | PREVIOUS day or month covers some cases |
| 10 | card's spend against its segment or BIN; merchant decline rate against its MCC | aggregation over a small-dimension key | expressible as an entity, but the key is permanently hot (every card of a BIN) |

## 8. What a client would change first

1. Replace the event mix in section 2 with a week of measured rates per type; reads and records follow from section 6 directly.
2. Decide whether outcomes arrive as their own events or on the attempt; it moves write volume by about half.
3. Put its own field names, MCC list, amount bands, fraud response codes and night hours (in the customer's time zone) in place of the ones here.
4. Confirm one device and IP namespace across app, web and card checkout, or drop the cross-channel keys.
5. Swap the 365-day "seen before" counts on combinations for first-seen values once the platform has them.

## 9. Sources

- [V] Visa, "Guidance to Guard Against Enumeration Attacks and Account Testing Schemes", Business News AI11312, 12 Aug 2021, read in full: https://usa.visa.com/content/dam/VCOM/global/support-legal/documents/visa-guidance-to-guard-against-enumeration-attacks.pdf
- [ST] Stripe Radar supported attributes, first 100,000 characters read through a summarising fetch tool: https://docs.stripe.com/radar/rules/supported-attributes
- [I8583] ISO 8583 data elements and processing codes, Wikipedia: https://en.wikipedia.org/wiki/ISO_8583
- [I20022] ISO 20022 pain.001 / pacs.008 element names, from search excerpts of the ISO 20022 MDR and bank guides (BNY, Huntington, Nordea); pages not opened.
- [EBA] EBA/GL/2018/05 fraud reporting under PSD2, fraud types; from a search excerpt, PDF not opened: https://www.eba.europa.eu/sites/default/files/document_library/960424/Consolidated%20EBA%20GL%20on%20fraud%20reporting_EN%20version.pdf
- [SIFT] Sift Events API changelog: `$login` fields `$failure_reason`, `$username`: https://developers.sift.com/docs/curl/events-api/reserved-events/login
- [FP] Fingerprint Smart Signals list: https://docs.fingerprint.com/docs/smart-signals-introduction
- [ATO] Account-takeover and authorised push payment indicators, search excerpts of vendor articles (Unit21, SEON, Group-IB); pages not opened, used only for the order-of-events idea.
- [PAT] US patent 11935075 "Card inactivity modeling", search excerpt only: velocity windows 5 to 270 days, breakdowns by card present, cross-border, declined, transaction type.
- [TRAF] Logins per user (NCR figure via an aggregator, old) and payments per consumer (Federal Reserve Diary of Consumer Payment Choice), search excerpts only; weak.
- [AL] `research/aliyun-authoring.md`; [AS] `research/authoring-survey.md`; key-set predecessor `research/reference-key-set.md`; schema `platform/src/main/protobuf/aggsys/defs/v1/defs.proto`.
