---
name: aisphere-specs
description: Draft or review feature requirements and implementation plans for the AISphere Mini AI Computing Platform. Use for new or revised Specs, release scope, and acceptance criteria.
---

# AISphere Specs

Read the repository [task](../../../task.md), [design](../../../design.md), and the nearest completed Spec. Inspect the current code and tests when describing the baseline. Treat the user's current scope decisions as authoritative for the feature.

## Spec layout

Create `Spec/YYYY-MM-DD-<feature>/` with `requirements.md` and `plan.md`. Update an existing feature directory when revising that feature. Follow the language and heading conventions of the existing documents. New Specs currently use English. Use repository-relative links.

- `requirements.md` describes the feature and its user-visible behavior. Include functional requirements, acceptance criteria, and the milestone boundary when relevant. For stateful actions, spell out eligible states, the acceptance point, response codes, retries, and the final result. Use a small table when outcomes depend on current state.
- `plan.md` describes where the implementation belongs, the order of work, and how to verify it. Map responsibilities to the current packages, identify compatibility with persisted data, and distinguish controlled fault cases from checks that need real kind.

## Acceptance criteria

- Tie each criterion to an observable result such as an HTTP response, SQLite row, Job or Pod identity, node allocation, or a browser state.
- For GPU handoff, wait for 4 GPU on A and 2 GPU on B before submitting the waiting task. Identify the event that releases capacity and compare the waiting Pod UID before and after handoff.
- Describe external actions and experiments as planned until they have run. Document exact startup and test commands in README when the implementation lands.
