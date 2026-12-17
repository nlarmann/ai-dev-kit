# Harbourline Freight: account background

## Company

* Third-party logistics provider, HQ Chicago (US Central time). About 900 employees.
* Around 25,000 shipments a month across full truckload (FTL), less-than-truckload (LTL) and parcel, carried by 40 contracted carriers.
* Around 1,500 shipper customers in three segments. **Enterprise** customers (about 150) have contractual on-time targets of 95% and receive an 8% freight credit on every late shipment. Mid-Market and SMB customers have a 90% target and no credits.
* "On time" in Harbourline's customer contracts means delivered on or before the promised delivery timestamp.
* Peak season runs from Thanksgiving through the first week of January.

## Databricks commercial position

| Item | Value |
|---|---|
| Commit | $540,000 for 12 months, 1 July 2026 to 30 June 2027 |
| Finance's approved monthly budget | $45,000 |
| Billed consumption, July 2026 | $38,900 |
| Billed consumption, August 2026 | $40,600 |
| September to November 2026 | See `billing_usage` in the ops snapshot |

## Statement of work (signed 24 July 2026)

**Engagement:** Lakehouse foundation and customer ETA portal. 26 weeks, from 3 August 2026 to 29 January 2027.

**Team:**

| Who | Allocation |
|---|---|
| Harbourline data engineering | 3 engineers, led by Dan Okafor |
| Harbourline analytics | 1 analyst (Mei Chen) |
| Harbourline data science | 1 data scientist (Ada Okonkwo) |
| Systems integrator (Northgate Consulting) | 2 contract data engineers; their contract ends **Friday 18 December 2026** |
| Databricks | DSA (you, from 1 December) and the account team |

**In scope:**

1. Unity Catalog workspace foundation, CI/CD and access model
2. Carrier tracking ingestion and medallion pipeline
3. Executive operations dashboard (on-time performance, in-transit board, customer health)
4. Ingestion of the transport management system (SQL Server) and Salesforce through Lakeflow Connect
5. Customer ETA portal. Non-functional requirement from the SOW: *"ETA updates visible to customers within 15 minutes of a carrier scan for in-transit shipments."*

## Milestone status (from the last fortnightly status report, 27 November 2026)

| # | Milestone | Planned | Status | Notes from the status report |
|---|---|---|---|---|
| M1 | Platform foundation (UC, CI/CD, access) | 28 Aug | Done 4 Sep | |
| M2 | Tracking pipeline, bronze/silver/gold | 25 Sep | Done 16 Oct | Three weeks late. Schedule moved to every 15 minutes on 22 Sep to meet the portal freshness requirement early. |
| M3 | Executive operations dashboard | 16 Oct | Live 30 Oct, **Amber** | Finance disputes on-time figures. Warehouse upsized 6 Oct after slowness complaints. |
| M4 | TMS and Salesforce ingestion (Lakeflow Connect) | 20 Nov | **Red**, not started | Waiting on the network and security review for SQL Server connectivity. Team capacity has gone to pipeline support. |
| M5 | Customer ETA portal | 29 Jan | **Amber**, about 25% | ETA model endpoint deployed 1 Oct. Portal front end not started. Needs promised delivery windows from the TMS (M4). |

## Steering committee

Usually meets every four weeks; the last one was 4 November. This review on 9 December is out of cycle, at Priya Shah's request.
