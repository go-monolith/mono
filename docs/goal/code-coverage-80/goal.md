# Goal

Code Coverage 80%

## Vision

Achieve 80%+ code coverage across all packages to ensure code reliability and catch regressions early. This comprehensive test coverage will make the Mono Framework production-ready and give developers confidence when making changes or refactoring code.

## Success Criteria

- [x] Overall code coverage reaches 80% or higher across all in-scope packages
- [ ] All tests are meaningful and test real scenarios, edge cases, and error paths (not just for coverage numbers)
- [ ] Any areas below 80% coverage have documented justification explaining why full coverage is impractical
- [x] Coverage metrics are visible and trackable: `make test-coverage` (HTML report), `make test-coverage-check` (80% floor, also in CI) and [Codecov](https://codecov.io/gh/go-monolith/mono)

## Context

Overall coverage is above 80% and CI fails below it. What remains is keeping it there with meaningful tests and justifying the packages below 80%. High test coverage enables:

- Safe refactoring with confidence
- Early detection of regressions
- Better documentation through tests
- Easier onboarding for new contributors

## Scope

### In Scope

- Root package `mono`
- `internal/*` - All internal implementation packages
- `pkg/*` - All public API packages
- `middleware/*` - Built-in middleware modules
- `plugin/*` - Built-in plugin modules
- `monotest/*` - Module test harness

### Out of Scope

- `examples/*` - Example implementations (not production code)
- `bench/*` - Performance benchmarks
- `test/integration/*` - Integration tests themselves
- Third-party code

The exclusions are set in `scripts/coverage-gate.sh` and `codecov.yml`, which must match.

---

*This goal is part of the Goal Driven Development (GDD) process.*
