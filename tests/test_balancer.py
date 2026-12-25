import pytest

from shard_balancer.balancer import (
    WeightedShardBalancer,
    NoNodesAvailableError,
    UnknownNodeError,
    DuplicateShardError,
)


def test_first_shards_distribute_across_all_nodes_before_repeating():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2", "no-3"])
    nodes_used = set()
    for i in range(3):
        node = balancer.add_shard(f"shard-{i}", weight=10)
        nodes_used.add(node)
    assert nodes_used == {"no-1", "no-2", "no-3"}


def test_new_shard_always_goes_to_least_loaded_node():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2"])
    balancer.add_shard("shard-grande", weight=100)  # vai para no-1 (primeiro, empatado)
    node = balancer.add_shard("shard-pequeno", weight=1)
    assert node == "no-2"  # no-1 ja esta mais carregado


def test_node_load_reflects_sum_of_assigned_shard_weights():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2"])
    balancer.add_shard("shard-a", weight=30)
    balancer.add_shard("shard-b", weight=20)
    assert balancer.node_load("no-1") + balancer.node_load("no-2") == 50


def test_duplicate_shard_id_raises():
    balancer = WeightedShardBalancer(nodes=["no-1"])
    balancer.add_shard("shard-a", weight=10)
    with pytest.raises(DuplicateShardError):
        balancer.add_shard("shard-a", weight=5)


def test_unknown_node_queries_raise():
    balancer = WeightedShardBalancer(nodes=["no-1"])
    with pytest.raises(UnknownNodeError):
        balancer.node_load("no-fantasma")
    with pytest.raises(UnknownNodeError):
        balancer.shards_on("no-fantasma")


def test_adding_node_rebalances_load_toward_the_new_node():
    balancer = WeightedShardBalancer(nodes=["no-1"])
    for i in range(10):
        balancer.add_shard(f"shard-{i}", weight=10)
    assert balancer.node_load("no-1") == 100

    balancer.add_node("no-2")
    assert balancer.node_load("no-2") > 0
    assert balancer.node_load("no-1") < 100


def test_adding_node_reduces_overall_load_variance():
    # cenario controlado: no-1 concentra 10 shards de peso igual (100 no
    # total) e no-2 esta vazio; com shards de granularidade fina, um 3o
    # no deve conseguir absorver carga suficiente para reduzir a
    # diferenca entre o no mais e o menos carregado.
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2"])
    for i in range(10):
        shard_id = f"shard-{i}"
        balancer._shard_assignment[shard_id] = "no-1"
        balancer._shard_weights[shard_id] = 10
    balancer._node_loads["no-1"] = 100

    variance_before = balancer.load_variance()
    balancer.add_node("no-3")
    variance_after = balancer.load_variance()
    assert variance_after < variance_before


def test_removing_node_redistributes_its_shards_to_remaining_nodes():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2"])
    balancer.add_shard("shard-a", weight=10)
    balancer.add_shard("shard-b", weight=10)

    total_before = balancer.total_load()
    moved_shards = balancer.remove_node("no-1")

    assert len(moved_shards) >= 1
    assert balancer.total_load() == total_before  # nenhum peso foi perdido
    with pytest.raises(UnknownNodeError):
        balancer.node_load("no-1")


def test_removing_the_last_node_raises():
    balancer = WeightedShardBalancer(nodes=["no-1"])
    balancer.add_shard("shard-a", weight=10)
    with pytest.raises(NoNodesAvailableError):
        balancer.remove_node("no-1")


def test_total_load_is_conserved_through_many_operations():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2", "no-3"])
    for i in range(20):
        balancer.add_shard(f"shard-{i}", weight=i + 1)

    total_before = balancer.total_load()
    balancer.add_node("no-4")
    assert balancer.total_load() == total_before

    balancer.remove_node("no-2")
    assert balancer.total_load() == total_before


def test_constructor_requires_at_least_one_node():
    with pytest.raises(NoNodesAvailableError):
        WeightedShardBalancer(nodes=[])


def test_load_variance_is_zero_for_perfectly_balanced_cluster():
    balancer = WeightedShardBalancer(nodes=["no-1", "no-2"])
    balancer.add_shard("shard-a", weight=10)
    balancer.add_shard("shard-b", weight=10)
    assert balancer.load_variance() == 0
