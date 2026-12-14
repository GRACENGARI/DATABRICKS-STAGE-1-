# Architecture Diagram — KoboPay Lakehouse

> Copy this into draw.io, Excalidraw, or Lucidchart.
> Or photograph a whiteboard version — either works for submission.

## Text description (for the README and slide 2)

```
DATA SOURCES                  INGESTION              STORAGE (Unity Catalog: kobopay)
─────────────────             ─────────────          ──────────────────────────────────────────────

Landing Volume                                        BRONZE
/reference/                                          ┌─────────────────────────────────┐
  users.csv           ──── spark.read (CSV) ──────►  │ users_raw                       │
  wallets.csv         ──── spark.read (CSV) ──────►  │ wallets_raw                     │
  banks.csv           ──── spark.read (CSV) ──────►  │ banks_raw                       │
  reasons.csv         ──── spark.read (CSV) ──────►  │ failed_payment_reasons_raw      │
                                                      └─────────────────────────────────┘
/transactions/
  txn_batch_1.csv  ┐                                 ┌─────────────────────────────────┐
  txn_batch_2.csv  │  Auto Loader (cloudFiles)        │ transactions_csv_raw            │
  ...              ├──── format=csv ─────────────►   │   streaming table               │
  txn_batch_6.csv  ┘   checkpoint ✓                  │   _rescued_data column          │
                                                      └────────────┬────────────────────┘
  txn_batch_7.json ──── Auto Loader ──────────────►  ┌────────────▼────────────────────┐
                        format=json                   │ transactions_json_raw           │
                        checkpoint ✓                  │   streaming table               │
                                                      └────────────┬────────────────────┘
                                                                   │
                                                      ─────────────▼─────────────────────
                                                      SILVER
                                                      ┌─────────────────────────────────┐
                                                      │ transactions                    │
                                                      │                                 │
                                                      │  DLT Expectations:              │
                                                      │  ✓ amount_ngn > 0 (drop)        │
                                                      │  ✓ txn_id NOT NULL (drop)       │
                                                      │  ✓ created_at NOT NULL (drop)   │
                                                      │  ✓ status in known set (warn)   │
                                                      │                                 │
                                                      │  Cleaning applied:              │
                                                      │  • dedup by txn_id              │
                                                      │  • bank name standardisation    │
                                                      │  • multi-format timestamp parse │
                                                      │  • WAT timezone column added    │
                                                      │  • enriched from reference tbls │
                                                      └────────────┬────────────────────┘
                                                                   │ bad rows
                                                      ┌────────────▼────────────────────┐
                                                      │ transactions_quarantine         │
                                                      │  _quarantine_reason column      │
                                                      └─────────────────────────────────┘
                                                                   │ good rows
                                                      ─────────────▼─────────────────────
                                                      GOLD (materialised views)
                                                      ┌─────────────────────────────────┐
                                                      │ failure_rate_by_bank    (Q1)    │
                                                      │ transfer_corridors      (Q2)    │
                                                      │ peak_hours              (Q3)    │
                                                      │ suspicious_accounts     (Q4)    │
                                                      │ double_charges          (⭐)    │
                                                      │ failed_but_debited      (⭐)    │
                                                      └────────────┬────────────────────┘
                                                                   │
                                                      ─────────────▼─────────────────────
                                                      DASHBOARD
                                                      Databricks SQL Dashboard
                                                      (6 charts answering board questions)

ORCHESTRATION
─────────────
Lakeflow Pipeline: kobopay_pipeline.py
  → runs all bronze → silver → gold in one pipeline
  → scheduled via Lakeflow Job: daily at 06:00 WAT
  → 2 retries on failure, email alerts on fail/success
```

## draw.io XML (import this)

Paste this into draw.io → Extras → Edit Diagram:

```xml
<mxGraphModel>
  <root>
    <mxCell id="0"/><mxCell id="1" parent="0"/>
    <!-- Landing Volume -->
    <mxCell id="2" value="Landing Volume&#xa;(kobopay.raw.landing)" style="shape=cylinder3;whiteSpace=wrap;html=1;fillColor=#dae8fc;strokeColor=#6c8ebf;" vertex="1" parent="1"><mxGeometry x="20" y="80" width="160" height="80" as="geometry"/></mxCell>
    <!-- Auto Loader -->
    <mxCell id="3" value="Auto Loader&#xa;(cloudFiles)" style="shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.lambda;fillColor=#FF9900;" vertex="1" parent="1"><mxGeometry x="240" y="100" width="60" height="60" as="geometry"/></mxCell>
    <!-- Bronze -->
    <mxCell id="4" value="BRONZE&#xa;transactions_raw&#xa;users_raw / wallets_raw&#xa;banks_raw / reasons_raw" style="rounded=1;fillColor=#fff2cc;strokeColor=#d6b656;align=left;" vertex="1" parent="1"><mxGeometry x="360" y="60" width="200" height="100" as="geometry"/></mxCell>
    <!-- Silver -->
    <mxCell id="5" value="SILVER&#xa;transactions&#xa;(clean, dedup, enriched)&#xa;+ quarantine table" style="rounded=1;fillColor=#d5e8d4;strokeColor=#82b366;align=left;" vertex="1" parent="1"><mxGeometry x="360" y="220" width="200" height="100" as="geometry"/></mxCell>
    <!-- Gold -->
    <mxCell id="6" value="GOLD&#xa;failure_rate_by_bank (Q1)&#xa;transfer_corridors (Q2)&#xa;peak_hours (Q3)&#xa;suspicious_accounts (Q4)&#xa;double_charges ⭐&#xa;failed_but_debited ⭐" style="rounded=1;fillColor=#f8cecc;strokeColor=#b85450;align=left;" vertex="1" parent="1"><mxGeometry x="360" y="380" width="200" height="140" as="geometry"/></mxCell>
    <!-- Dashboard -->
    <mxCell id="7" value="Databricks Dashboard" style="shape=mxgraph.mockup.containers.browserWindow;fillColor=#e1d5e7;strokeColor=#9673a6;" vertex="1" parent="1"><mxGeometry x="360" y="580" width="200" height="60" as="geometry"/></mxCell>
    <!-- Arrows -->
    <mxCell id="8" edge="1" source="2" target="3" parent="1"><mxGeometry relative="1" as="geometry"/></mxCell>
    <mxCell id="9" edge="1" source="3" target="4" parent="1"><mxGeometry relative="1" as="geometry"/></mxCell>
    <mxCell id="10" edge="1" source="4" target="5" parent="1"><mxGeometry relative="1" as="geometry"/></mxCell>
    <mxCell id="11" edge="1" source="5" target="6" parent="1"><mxGeometry relative="1" as="geometry"/></mxCell>
    <mxCell id="12" edge="1" source="6" target="7" parent="1"><mxGeometry relative="1" as="geometry"/></mxCell>
  </root>
</mxGraphModel>
```
