# FAQ

**Can I change the customer's code?**
Yes. The replica is yours. Keep the original somewhere (for example a git branch) so you can show before and after.

**Can I access Harbourline's production workspace?**
No. Production information comes from the ops snapshot (`harbourline_ops`) and the documents in `context/`.

**The replica data is smaller than production. Does that matter?**
The replica holds about two months of tracking events and 18 months of shipments. Production is larger. The code is the same.

**Some features aren't available in Free Edition.**
Free Edition is serverless only and has usage limits. If something you want to propose can't be built there (for example cluster policies or classic compute settings), write it as code or configuration and explain how it would be applied in Harbourline's workspace.

**Are the dollar figures list prices?**
They are Harbourline's contracted rates for this exercise, in `harbourline_ops.list_prices`. Use them as given.

**What date is it in the scenario?**
The steering review is on Wednesday 9 December 2026. The snapshot runs to 30 November 2026.

**Do I have to build everything in section 5 of the brief?**
No. An incomplete build is fine if your story is credible and you're clear about what is and isn't done.

**Can I ask the panel questions during the meeting?**
Yes. They will answer in role.

**My job failed with a quota or capacity error.**
Free Edition has limits on concurrent compute. Wait a few minutes and re-run, or run the notebooks one at a time. Tooling problems don't extend the 4-hour window.
