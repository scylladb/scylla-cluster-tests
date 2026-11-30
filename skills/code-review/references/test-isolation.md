# Test Isolation

Detail for SKILL.md Check 13. A leaking unit test passes in the order CI runs
today and fails in another order, in a test that has no link to it. The linters
do not see it. The victim fails far from the cause, so the review is the
cheapest place to catch it.

`sct.py unit-tests` runs `pytest -n4 --dist loadscope`: a module stays on one
worker, in file order, and the modules that share a worker change from run to
run. So the victim of a leak is usually in another module, and a test that
depends on an earlier test of its own module fails only in random order.

The rules for writing isolated tests are `UT-15` (`FakeRemoter`), `UT-16`
(environment, files, paths), and `UT-17` (Singleton state) in
`skills/writing-unit-tests/`.

## The question

For each changed test, fixture, or `conftest.py`: what does it create or change
that outlives the test, and what restores it?

## What the unit conftest restores

`unit_tests/unit/conftest.py` restores this state after every test under
`unit_tests/unit/`. The fixtures are function-scoped and autouse.

| Fixture | Restores |
|---|---|
| `restore_environ` | `os.environ` |
| `restore_singletons` | the `Singleton` registry: the instances a test creates are dropped |
| `restore_test_config` | the class attributes of `TestConfig` and the attributes of its instance |
| `fake_remoter` | `FakeRemoter.result_map`: each test starts with an empty one |
| `drain_spot_provision_outcomes` | `TestConfig.SPOT_PROVISION_OUTCOMES` |
| `clear_docker_host_checks` | `sdcm.cluster._DOCKER_HOST_CHECKS` |
| `restore_logging_config` (on request) | handlers, levels, and flags of all loggers, and `sys.excepthook` |

A change that one of these restores is safe. `fake_remoter`,
`drain_spot_provision_outcomes`, and `clear_docker_host_checks` empty their state
when the test starts. The other fixtures take a snapshot when the test starts, so
they keep a change made earlier: at import time, or in a `module`, `session`, or
`class` fixture.

## State that the test restores itself

This is the list of known cases. Each needs `monkeypatch`, `patch`, a `yield`
with cleanup after it, or a finalizer, so that it is undone when the test fails.

- Everything under `unit_tests/integration/`: its conftest has no autouse restore.
- A statement at module level of a test file, such as `os.environ[...] = ...`.
  It runs at collection and stays for the session.
- A change made in a `module`, `session`, or `class` fixture, and a mutable
  object that such a fixture hands to tests that write to it (a moto bucket, a
  dict, a fake cluster).
- A class attribute or a module global, on any class but `TestConfig` and
  `FakeRemoter.result_map`: `SctEvent._sct_event_types_registry = ...`.
- State inside a `Singleton` instance that existed before the test. The registry
  restore keeps the instance, with the values the test put in it.
- `Cls._instances = {}`: it puts a registry of its own on the class, outside the
  restored one.
- A thread, a pool, an executor, a remoter, or a pinger that the test starts.
- Logging handlers and `sys.excepthook`, when the test does not request
  `restore_logging_config`.
- `patch(...).start()` with no `stop()`, `sys.path`, `sys.argv`, the working
  directory, and a cache (`lru_cache`, `cached_property` on a shared object).
- A fixed path outside `tmp_path`, a fixed port, or a fixed resource name. Two
  xdist workers use it at the same moment.
- An object built from a shared constant, when the production class keeps the
  caller's `dict` or `list` and changes it in place.

## Process-wide state in `sdcm/`

Check 13 also runs on a diff under `sdcm/` that adds state that lives for the
whole process: a module-level or class-level mutable container, a write to
`os.environ`, a new `Singleton`, a cache, or a class that stores the `dict` or
`list` its caller passed in. Every unit test that reaches this code shares the
state. Ask which fixture resets it. When none does, ask for an autouse fixture
in `unit_tests/unit/conftest.py` in the same pull request, as
`drain_spot_provision_outcomes` and `clear_docker_host_checks` are.

## What a leak looks like in a diff

- `Cls.attr = ...`, `module.attr = ...`, or `Cls._instances = {}` in a test or a fixture.
- `os.environ[...] = ...` at module level, in a wider-scoped fixture, or in an integration test.
- A `yield` fixture that sets state before the `yield` and does nothing after it, or no `yield` at all.
- A fixture or test that builds an object with a thread, a pool, or a remoter, and has no `stop()`, `shutdown()`, or finalizer.
- `scope="module"` or `scope="session"` on a fixture that returns a mutable object, or a backend that tests write to.
- `Singleton._instances.clear()`, which drops the singletons the test does not own.
- A test that reads something that another test in the file creates.
- A production `__init__` or setter that stores the caller's `dict` or `list`, or a getter that returns the internal one.

## Prove it

In a local review, run the changed file alone, then in random order, then the
whole directory in one process in random order:

```bash
uv run python -m pytest unit_tests/unit/test_changed.py -n0
uv run python -m pytest unit_tests/unit/test_changed.py -n0 --random-order
uv run python -m pytest unit_tests/unit -m "not integration" -n0 --random-order-bucket=global
uv run python -m pytest unit_tests/integration -m integration -n0 --random-order-bucket=global
```

A failing run prints its seed. Put `--random-order-seed=<seed>` in the finding,
so that the author can replay the order. In CI, trace the leak in the code: the
review never runs code from the pull request there.

## Report

Name the state and the line that changes it in each finding.

- 🚫 blocker: a leak you traced to a test that fails because of it. Name the test, and the seed when you have one.
- 🔧 important: a leak you traced, with no victim today. The next test that reads the state fails.
- ❓ question: a leak you did not prove. Name the test that could see it.

## Known incidents

| Leaked state | Mechanism | Victim | Fix |
|---|---|---|---|
| `tester_obj` on `TestConfig` | a test set it on the singleton and never reset it | later tests that read `TestConfig` | restore `TestConfig` |
| `SCTDedicatedHosts.hosts`, `SCTCapacityReservation.reservations` | an autouse fixture assigned a new dict to the class attribute and never restored it | `test_longevity` teardown calls boto3 with a fake region; `test_tester_subclass` counts an extra ERROR event | `monkeypatch.setattr`, restored after each test |
| module-scoped test id and tests that depend on each other | later tests expect the VM and the tag an earlier test created | `KeyError: 'test-vm-1'` in random order | a test id per test, a `vm` fixture, cleanup after each test |
| shared moto bucket | a test overwrote an object in a module-scoped bucket | a test that reads the object | a project of its own per test (`SCT_GCE_PROJECT`) |
| a running thread | a `RemoteCmdRunner` was never stopped, so its `SSHPingThread` kept dialing `10.0.0.1:22` | the network guard failed whichever test ran at that moment | stop the runner in a finalizer |
| shadowed `Singleton` registry | `OciService._instances = {}` put a dict on the class, and the mocked service stayed in it | every later `OciService()` | build the service inside `patch.dict(Singleton._instances)` |
| `TestConfig` and logging config | `ClusterTester.setUp` sets the test id, the tester object, queues, and flags | any later test that reads `TestConfig` | restore `TestConfig` and logging after the test |
| environment variables exported by SCT code | `SCT_CLUSTER_BACKEND`, `SCT_REGION_NAME`, `SCT_GCE_DATACENTER` | later config loading | the autouse environment restore |
| a shared constant aliased by production code | `HelmValues` kept the dict it was built from, and `set()` changed it in place | tests that read `BASE_HELM_VALUES` | `deepcopy` on init and in `as_dict()` |
| class-level buffer in `sdcm/` | provisioning appended to `TestConfig.SPOT_PROVISION_OUTCOMES` | `test_sct_provision_resources_command.py` read the wrong `submit_event` call, for some orders | the autouse `drain_spot_provision_outcomes` |
| `FakeRemoter.result_map` | tests assigned the class attribute and nothing reset it | a later test got the command results of an earlier one | the autouse `fake_remoter` gives each test an empty map |
