# Top-N probability of peak over several years

The top-N load-share rule ([top_n_load_share_allocation.md](top_n_load_share_allocation.md)) applied to several years of load, with the years combined on month × day-type × hour cells. Code: `utils/data_prep/marginal_costs/methods/top_n_pop.py`. Built for the MD BGE and Pepco bulk transmission variant `top150_hist3yr` (RDP-302), which was considered and rejected for the 2026 MD report and is not used by any scenario ([decision](../../decisions/2026_md_hp_rates/marginal_costs/bulk_transmission.md#variant-3-year-top-150-by-cell-bge-pepco)).

## Why cells

Averaging the top hours of several years date by date does not work: 2023-07-27 and 2025-07-27 fall on different weekdays, and a holiday moves. Instead each year's top hours are reduced to _when_ they happen in the shape of a year (which month, weekday or weekend-and-holiday, which hour), and only those shapes are averaged. The cells are the ones the KDE probability of peak uses ([probability_of_peak_kde.md](probability_of_peak_kde.md)).

## Formula

For each history year $y$ with hourly load $L_h$, let $T_y$ be its $N$ highest-load hours. Each top hour's share is

$$w_h = \frac{L_h}{\sum_{k \in T_y} L_k}, \quad h \in T_y,$$

so the shares of one year sum to 1. With $c(h)$ the month × day-type × hour cell of hour $h$ and $Y$ the set of history years, the probability of peak of cell $c$ is

$$PoP_c = \frac{1}{|Y|} \sum_{y \in Y} \sum_{h \in T_y,\ c(h) = c} w_h .$$

It sums to 1 over the 576 cells. Each year counts $1/|Y|$ whatever its load level, so one extreme year moves at most a third of the cost (for three years).

On the target calendar, with $D_c$ the number of days of cell $c$'s month and day type and $C$ the annual `$/kW-yr`, every hour of cell $c$ costs

$$MC_h = \frac{C \cdot PoP_c}{D_c} \ \text{per kWh}.$$

A flat 1 kW load pays $C$ exactly. The expansion is `pop_kde.allocate_annual_cost_by_pop`.

Day types follow `pop_kde.label_hour_types`: weekend-and-holiday is Saturday, Sunday and the US federal holidays (5 U.S.C. § 6103, observed Friday or Monday; Juneteenth from 2021). Hours are hour-beginning in local **standard** time, so a 17:00 EDT peak is cell hour 16.

## What changes compared with plain top-N

- **More hours carry cost.** A top hour on a July weekday at 16:00 puts its share on every July weekday at 16:00 of the target year. On BGE's 2025 load alone, 150 top hours become 892 nonzero hours and the peak hourly cost falls from `$0.43` to `$0.16/kWh`. Monthly totals are unchanged by this step.
- **Averaging changes the monthly split.** A season that peaked in only one history year keeps only that year's third.

## Inputs

The load is naive local standard time, each year on its own dates (a leap year keeps February 29). For PJM, `pjm_hive_load` with `history_years` converts the stored `America/New_York` stamps to `standard_tz(utility, state)` before labelling.
