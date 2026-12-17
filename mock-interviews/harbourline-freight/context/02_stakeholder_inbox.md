# Stakeholder inbox

Messages forwarded to you since you took over the account, oldest first.

---

### 1. Handover note from the previous DSA

**From:** Ravi Menon (Databricks DSA)
**To:** you
**Date:** Fri 27 Nov 2026

> Hi, here's the Harbourline handover. Sorry it's rushed.
>
> * Relationships: Priya is the sponsor and is under a lot of pressure from the CEO over the portal. Marcus has been friendly but got noticeably colder after the October invoice. Dan is very capable and protective of his pipeline; he built most of it himself over the summer. Elena is careful and slow to approve things, but once she signs off, it sticks.
> * Cost: I flagged the October jump to Dan. His view is that it's data growth plus the 15-minute schedule the portal needs. I haven't had time to dig in properly. Elena's team exported the system tables for us (Sep to Nov), so you have something to work with.
> * Dashboard: Finance says the on-time number is wrong. Dan says the logic was agreed with Ops. I haven't seen the two definitions side by side.
> * M4: Elena's team needs a design for SQL Server connectivity before they'll open the firewall. I owed them a doc and didn't get to it.
> * Northgate's two contractors finish on 18 Dec. Priya was hoping to extend them but Marcus said no while spend is like this.
>
> Good luck. Ping me if anything's unclear.

---

### 2. Finance

**From:** Marcus Feld (Finance Director)
**To:** Priya Shah; cc: you
**Date:** Wed 2 Dec 2026
**Subject:** Databricks: November invoice

> Priya,
>
> The November Databricks invoice came in at roughly $106k. The approved budget is $45k a month. September was about $42k, so we have gone up two and a half times in two months, and nobody warned me in advance.
>
> I need three things for the CFO by the end of next week:
>
> 1. Why it happened, in plain English.
> 2. What we'll be spending in January, and when we run out of commit at this rate.
> 3. Who is spending it. I can't charge anything back to Data Science, Analytics or the portal programme because I can't tell what belongs to whom.
>
> To be clear: I'm not approving any further commit or contractor extensions until I have a credible plan. If the plan is "trust us, it'll come down", the answer will be no. I'd rather pause non-essential workloads than go back to the CFO without numbers.
>
> Marcus

---

### 3. Customer Operations

**From:** Kofi Mensah (Head of Customer Operations)
**To:** Priya Shah; cc: you, Dan Okafor
**Date:** Thu 3 Dec 2026
**Subject:** Exec dashboard numbers and the ETA board

> Priya, two things I won't be able to raise in person on Wednesday.
>
> 1. **On-time %.** In the Apex Foods quarterly review last week, my team presented 92% on-time from the exec dashboard. Apex put up their own scorecard showing about 80% and asked whether we were measuring the same thing. It was embarrassing. Our billing team is also issuing late-delivery credits every month, and I can't reconcile those with 92%. Three other Enterprise accounts have QBRs in January. I need one number we can stand behind.
> 2. **In-transit board.** The dispatch team says the board is often half an hour or more behind the carrier portals, even though we were told it updates every 15 minutes. If that's what customers will see in the ETA portal, we have a problem.
>
> Kofi

---

### 4. Data engineering

**From:** Dan Okafor (Lead Data Engineer)
**To:** you
**Date:** Fri 4 Dec 2026, Slack DM

> hey, welcome aboard 👋 quick context before wednesday so we're not surprised in front of Marcus:
>
> - spend is mostly the price of the 15 min schedule. the SOW says 15 minutes, so we can't go back to hourly without breaking the portal requirement
> - the warehouse got bumped to Medium because the dashboard was timing out for execs. if we drop it back down, the complaints come back
> - data volume is growing ~3% a month, so some growth is expected
> - honestly the team is maxed. we have peak season, contractors leaving on the 18th, and M4/M5 to deliver. I'm not keen on a big refactor right now unless it's clearly worth it
> - if the portal date has to move I'd rather we say so now than in January
>
> happy to walk you through the code anytime

---

### 5. Platform and security

**From:** Elena Rossi (Platform & Security Engineering Lead)
**To:** you
**Date:** Fri 4 Dec 2026
**Subject:** Ops export + a few concerns

> Hi,
>
> The system-table export you asked for is attached (Sep to Nov). A few things on my side:
>
> * We have no cluster policies today. People create what they need. I want guardrails, but last time I proposed restrictions Data Science escalated to Priya and it went nowhere. If we do this, I need it to be defensible and not to block legitimate work.
> * `shared-etl-prod` uses no-isolation shared access mode. That came up in our internal audit prep and I'd like it gone.
> * Lakeflow Connect for the TMS: I still need a connectivity design (what connects to what, through which network path, with which credentials) before I'll take it to the change board. The change board's last meeting before the freeze is **Thu 17 Dec**.
> * One of the jobs in the export belongs to a contractor who left in October. I haven't touched it, because I don't know whether anything depends on it.
>
> Elena

---

### 6. Executive sponsor

**From:** Priya Shah (VP Data & Analytics)
**To:** you
**Date:** Mon 7 Dec 2026
**Subject:** Wednesday

> Thanks for picking this up at short notice.
>
> What I need out of Wednesday:
>
> * An honest picture of what's actually wrong. I'm hearing different stories from Finance, Ops and Engineering.
> * A plan that gets Marcus comfortable on cost **and** keeps the portal on 29 January if at all possible. Our CEO has already told our top 20 customers about it.
> * Clear decisions we can make in the room, and who owns what afterwards.
>
> Please don't bring 30 slides. Bring evidence.
>
> Priya
