"""Tasks that run only when something is true, when an output changed or as
soon as one of several others succeeded."""

import threading
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from history import failure_reason, reasons

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@dataclass
class Order:
    id: int
    total: float


class Shop:
    """What the shop answers, and what was loaded from it."""

    def __init__(self) -> None:
        self.orders: list[Order] | None = []
        self.loaded: list[list[int]] = []


@pytest.fixture
def shop() -> Shop:
    return Shop()


def orders_from(shop: Shop) -> vf.Task:
    @vf.task
    def orders() -> list[Order]:
        if shop.orders is None:
            raise ConnectionError("the shop is down")
        return shop.orders

    return orders


def big_sale(orders: list[Order]) -> bool:
    return any(order.total > 100 for order in orders)


def small(order: Order) -> bool:
    return order.total < 10


def loader(shop: Shop, depends_on: Any) -> vf.Task:
    @vf.task(depends_on=depends_on)
    def load(orders: list[Order]) -> None:
        shop.loaded.append([order.id for order in orders])

    return load


def test_a_condition_reads_the_outputs_named_by_its_parameters(
    store: Path, shop: Shop
) -> None:
    @vf.task
    def report(load: None) -> str:
        return "sent"

    flow = vf.Flow("shop", [orders_from(shop), loader(shop, vf.when(big_sale)), report])
    shop.orders = [Order(1, 5.0)]
    quiet = vf.run(flow, store=store)
    assert quiet.ok
    assert quiet.tasks["load"] == quiet.tasks["report"] == "skipped"
    assert reasons(store, quiet.run_id, "load")[-1] == "`big_sale` is false"

    shop.orders = [Order(1, 5.0), Order(2, 500.0)]
    assert vf.run(flow, store=store).outputs["report"] == "sent"
    assert shop.loaded == [[1, 2]]


def test_a_condition_can_read_a_task_the_body_does_not(store: Path, shop: Shop) -> None:
    @vf.task(depends_on=vf.when(lambda orders: orders[0]["total"] > 1, name="paid"))
    def thank() -> str:
        return "thanks"

    flow = vf.Flow("shop", [thank, orders_from(shop)])
    assert "orders --> thank" in flow.to_mermaid()
    shop.orders = [Order(1, 0.0)]
    skipped = vf.run(flow, store=store)
    assert reasons(store, skipped.run_id, "thank")[-1] == "`paid` is false"
    shop.orders = [Order(1, 2.0)]
    assert vf.run(flow, store=store).outputs["thank"] == "thanks"


def test_a_condition_without_hints_gets_what_the_task_gets(
    store: Path, shop: Shop
) -> None:
    paid = vf.when(lambda orders: orders[0].total > 1)
    flow = vf.Flow("shop", [orders_from(shop), loader(shop, paid)])
    shop.orders = [Order(1, 2.0)]
    assert vf.run(flow, store=store).tasks["load"] == "done"


@pytest.mark.parametrize(
    ("test", "why"),
    [
        (lambda orders: orders[5], "condition `when`: IndexError"),
        (lambda orders: len(orders), "it returned int, not True or False"),
        (lambda orders: None, "it returned NoneType, not True or False"),
    ],
)
def test_a_condition_without_an_answer_fails_the_task(
    store: Path, shop: Shop, test: Any, why: str
) -> None:
    flow = vf.Flow("shop", [orders_from(shop), loader(shop, vf.when(test))])
    done = vf.run(flow, store=store)
    assert done.tasks["load"] == "failed"
    assert why in failure_reason(store, done.run_id, "load")


def test_a_wrong_hint_in_a_condition_is_refused(store: Path, shop: Shop) -> None:
    def wrong(orders: int) -> bool:
        return orders > 1

    flow = vf.Flow("shop", [orders_from(shop), loader(shop, vf.when(wrong))])
    with pytest.raises(ValueError, match="is a list where it needs an integer"):
        vf.run(flow, store=store)


def test_a_condition_names_the_input_it_cannot_read(store: Path, shop: Shop) -> None:
    @vf.task
    def orders():  # type: ignore[no-untyped-def]
        return "none"

    flow = vf.Flow("shop", [orders, loader(shop, vf.when(big_sale))])
    done = vf.run(flow, store=store)
    assert "input `orders`" in failure_reason(store, done.run_id, "load")


def test_the_same_output_is_not_loaded_twice(store: Path, shop: Shop) -> None:
    flow = vf.Flow("shop", [orders_from(shop), loader(shop, vf.changed("orders"))])
    shop.orders = [Order(1, 5.0)]
    first = vf.run(flow, store=store)
    second = vf.run(flow, store=store)
    assert (first.tasks["load"], second.tasks["load"]) == ("done", "skipped")
    why = f"`orders` did not change since run {first.run_id}"
    assert reasons(store, second.run_id, "load")[-1] == why

    # The shop goes down in between, and the change is still seen after it.
    shop.orders = None
    assert not vf.run(flow, store=store).ok
    shop.orders = [Order(2, 5.0)]
    assert vf.run(flow, store=store).tasks["load"] == "done"
    assert shop.loaded == [[1], [2]]


def mirrors(answered: threading.Event) -> list[vf.Task]:
    @vf.task
    def slow() -> str:
        assert answered.wait(20)
        return "slow"

    @vf.task
    def fast() -> str:
        return "fast"

    return [slow, fast]


def test_the_first_answer_is_enough(store: Path) -> None:
    answered = threading.Event()
    slow, fast = mirrors(answered)

    def has_text(slow: str | None, fast: str | None) -> bool:
        return bool(slow or fast)

    @vf.task(depends_on=[vf.any_of(slow, fast), vf.when(has_text)])
    def read(slow: str | None, fast: str | None) -> str | None:
        answered.set()
        return slow or fast

    done = vf.run(vf.Flow("mirrors", [slow, fast, read]), store=store)
    assert done.ok
    assert done.outputs["read"] == "fast"
    assert done.outputs["slow"] == "slow"


def test_no_answer_at_all_skips_the_task(store: Path, shop: Shop) -> None:
    shop.orders = None

    @vf.task(depends_on=[vf.any_of("orders")])
    def read(orders: list[Order] | None) -> None: ...

    done = vf.run(vf.Flow("shop", [orders_from(shop), read]), store=store)
    assert done.tasks["read"] == "skipped"


def test_a_mapped_task_decides_on_the_whole_list(store: Path, shop: Shop) -> None:
    @vf.task(depends_on=vf.when(big_sale))
    def pack(order: Order) -> int:
        return order.id

    flow = vf.Flow("shop", [orders := orders_from(shop), pack.map(over=orders)])
    shop.orders = [Order(1, 5.0)]
    assert vf.run(flow, store=store).tasks["pack"] == "skipped"
    shop.orders = [Order(1, 5.0), Order(2, 500.0)]
    assert vf.run(flow, store=store).outputs["pack"] == [1, 2]


def test_verified_runs_after_a_task_that_something_checks(store: Path) -> None:
    @vf.task(verify=[vf.check(lambda text: text != "")])
    def summary() -> str:
        return "short"

    @vf.task(depends_on=vf.verified(summary))
    def publish(summary: str) -> str:
        return summary.upper()

    done = vf.run(vf.Flow("news", [summary, publish]), store=store)
    assert done.tasks["summary"] == "verified"
    assert done.outputs["publish"] == "SHORT"

    @vf.task(name="summary")
    def unchecked() -> str:
        return "short"

    with pytest.raises(ValueError, match="which has no verifier or approval"):
        vf.run(vf.Flow("news", [unchecked, publish]), store=store)


def test_mistakes_are_refused_when_the_flow_is_made(shop: Shop) -> None:
    orders = orders_from(shop)

    async def later(orders: Any) -> bool:
        return True

    with pytest.raises(TypeError, match="not an async one"):
        vf.when(later)
    with pytest.raises(TypeError, match=r"vf\.any_of needs at least one task"):
        vf.any_of()
    with pytest.raises(TypeError, match="needs the run parameters order"):
        flow = vf.Flow("shop", [orders, loader(shop, vf.when(lambda order: True))])
        vf.run(flow)
    with pytest.raises(TypeError, match="reads `load`, which is neither another"):
        vf.Flow("shop", [orders, loader(shop, vf.when(lambda load: True))])
    with pytest.raises(TypeError, match="reads `order`, which is neither another"):
        each = vf.task(lambda order: order, name="each", depends_on=vf.when(small))
        vf.Flow("shop", [orders, each.map(orders)])
    with pytest.raises(TypeError, match="load: `orders` is None when another"):
        vf.Flow("shop", [orders, loader(shop, vf.any_of(orders))])

    @vf.task(depends_on=[vf.any_of(orders), vf.when(big_sale)])
    def count() -> int:
        return 1

    with pytest.raises(TypeError, match="condition `big_sale`: `orders` is None"):
        vf.Flow("shop", [orders, count])
    # It is needed on its own too, so it is never None.
    vf.Flow("shop", [orders, loader(shop, [orders, vf.any_of(orders)])])
    assert repr(vf.changed(orders, "x")) == "<vetflow condition changed(orders, x)>"


def test_a_verifier_can_see_one_of_several_tasks(shop: Shop) -> None:
    model = vf.openai("m", base_url="http://127.0.0.1:9")
    judge = vf.judge("Is it right?", model, sees=["orders"])

    @vf.task(depends_on=vf.any_of("orders"), verify=[judge])
    def total() -> int:
        return 1

    vf.Flow("shop", [orders_from(shop), total])


def test_a_condition_reads_the_parameters_of_the_run(shop: Shop, store: Path) -> None:
    shop.orders = [Order(1, 500.0)]

    def is_monday(day: date) -> bool:
        return day.weekday() == 0

    def is_wanted(orders: list[Order], country: str = "es") -> bool:
        return country == "es" and bool(orders)

    conditions = [vf.when(is_monday), vf.when(is_wanted)]
    flow = vf.Flow("shop", [orders_from(shop), loader(shop, conditions)])

    assert vf.run(flow, store=store, day="2026-12-28").outputs["load"] is None
    assert shop.loaded == [[1]]
    vf.run(flow, store=store, day="2026-12-29")
    vf.run(flow, store=store, day="2026-12-28", country="fr")
    assert shop.loaded == [[1]]

    with pytest.raises(TypeError, match="needs the run parameters day"):
        vf.run(flow, store=store)


def test_a_condition_inside_a_nested_flow_reads_its_parameters(
    shop: Shop, store: Path
) -> None:
    shop.orders = [Order(1, 500.0)]
    load = loader(shop, vf.when(lambda city: city == "Lugo"))
    inner = vf.Flow("shop", [orders_from(shop), load])

    one = vf.Flow("one", [inner.as_task(load, params={"city": "Lugo"})])
    vf.run(one, store=store)
    assert shop.loaded == [[1]]
    vf.run(vf.Flow("any", [inner.as_task(load)]), store=store, city="Vigo")
    assert shop.loaded == [[1]]
