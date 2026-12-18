# LMI program participation rates

How we choose the share of eligible households that receive a low-income bill program in our bill and BAT runs, and how the model applies it. Each project records its own choice in `context/decisions/`; the first is [Maryland's 28%](../../decisions/2026_md_hp_rates/lmi/participation_rate.md).

## Why a rate is needed

ResStock tells us which homes are income-eligible for a program, not which ones are enrolled. Most eligible households never enroll, so giving the benefit to every eligible home overstates what the program does for bills, and how much switching to a heat pump changes it. We run two cases:

- **100%**, the upper bound: every eligible home gets the benefit.
- **The observed rate**: the share of eligible households that actually receive it.

## The rule

**The rate is participants divided by eligible households, both taken from a citable published source.** The best source states the rate itself. Otherwise it must state both counts, and we divide them.

A source qualifies when:

1. **It defines the eligible population** by income limit and geography, and says where the count comes from (usually the Census ACS).
2. **The participant count matches that definition:** the same program, income limit, geography and year (or adjacent years).
3. **It is published** by the program administrator, the regulator, a party in a regulatory proceeding, or an evaluation commissioned by one, so we can cite a page.

In order of preference:

1. A rate the administrator or regulator publishes, such as a program's annual report to the legislature.
2. A rate or both counts in a utility filing, such as rate case testimony or a low-income program filing. These are usually for one utility's territory.
3. An independent program evaluation.

## Checks

Before using a rate, test it:

- **Is it current?** A rule change that widens eligibility or enrolls households automatically changes both counts. Check that the newest recipient count, divided by an eligible count at the same income limit, gives a similar rate.
- **Does an independent count of eligible households agree?** Tabulate eligible households from Census ACS PUMS (household income against the poverty threshold for the household's size, at the program's limit) and divide the published recipient count by it. Count households, not people, and do the threshold arithmetic in floating point: an integer column for household size can overflow and inflate the count.
- **Is it stable?** Compare with earlier years of the same report and with other sources. A rate that stands far from all the others needs an explanation before we use it.
- **Is there a utility figure?** Look in the utility's latest rate case and low-income program filings. Use a utility figure only if it meets the rules above for that utility's territory.

## Pitfalls

- **Planning targets are not eligible counts.** Budget documents often give the number of households an agency "anticipates serving". Dividing recipients by that target overstates participation. Maryland's earlier 48% came from such a number.
- **Mismatched income limits.** A federal LIHEAP denominator at 60% of state median income does not match a state program limited to 175% or 200% of the poverty level.
- **Recipient counts without an eligible count.** Utilities often report how many customers received help, but not how many are eligible. Do not build an eligible count by mapping counties to utility territories: territories do not follow county lines.
- **The model as the denominator.** Dividing recipients by the eligible homes in ResStock makes the rate depend on our own sampling and income assignment. The eligible count must come from outside the model.
- **Categories we don't model.** Recipient counts may include households the model cannot identify, such as subsidized or sub-metered housing. Note in the decision what share they are; the ratio holds only if both counts include them.

## How the model applies it

`--lmi-participation-rates` takes one or more rates per build, for example `1.0 0.28`, and writes one set of LMI columns per rate. For Maryland the logic is in `utils/post/apply_md_ohep_to_master_bills.py` (`_sample_md_participation`), with shared helpers in `utils/post/lmi_common.py`:

- Participants are drawn from **income-eligible** buildings (OHEP Poverty Levels 1–5), the same population as the rate's denominator, and not from buildings that happen to receive a grant at that stage. Income and household size don't change with an upgrade, so the before and after tables have the same participants. A participant whose fuel or usage earns no grant at a stage receives nothing there.
- The number drawn is the rate times the number of income-eligible buildings, rounded.
- In `weighted` mode, a building's chance is proportional to 1 / (percent of the poverty level), so the poorest homes are most likely to enroll. Each building gets a fixed random key from its ID and the seed (`select_participants_weighted_stable` in `lmi_common.py`), and the buildings with the highest keys participate. Adding or removing other buildings, for example building one utility alone or two together, changes the selection only at the margin. `uniform` gives every eligible building the same chance.
- The draw is seeded (default 42), so a rerun picks the same buildings.

The rate is applied to the modeled population as a whole. It does not vary by utility, county or heating fuel unless the decision says so.

**Fixed in December 2026:** the draw used to be made separately before and after the upgrade, from buildings with a grant at each stage. Two Maryland homes with no heating fuel earn a grant only after the heat pump, and that reshuffled the whole draw: in a test of BGE and Pepco at 48%, 182 of 562 participants differed between the stages. Other states (NY, RI, CT) still use the older `select_participants_weighted`.
