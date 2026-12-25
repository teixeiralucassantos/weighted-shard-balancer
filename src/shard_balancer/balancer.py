from typing import Dict, List


class NoNodesAvailableError(Exception):
    pass


class UnknownNodeError(Exception):
    pass


class DuplicateShardError(Exception):
    pass


class WeightedShardBalancer:
    """Distribui shards de peso variavel (ex: tamanho em bytes, taxa de
    requisicoes) entre nos de um cluster, tentando manter a carga TOTAL
    por no o mais equilibrada possivel -- diferente de um particionador
    por faixa de chaves, aqui cada shard tem um peso proprio e o
    algoritmo decide em qual no colocar cada shard (e para onde mover
    shards existentes) para minimizar o desequilibrio de carga entre
    nos, nao a quantidade de shards por no.

    Usa uma heuristica gulosa (semelhante ao algoritmo LPT -- Longest
    Processing Time -- de balanceamento de carga): cada novo shard vai
    para o no com MENOR carga atual. Quando um no e adicionado ao
    cluster, shards sao movidos dos nos mais carregados para o novo no
    ate que a carga fique equilibrada; quando um no e removido, seus
    shards sao redistribuidos para os nos restantes, sempre para o
    menos carregado primeiro, para minimizar o desequilibrio resultante.
    """

    def __init__(self, nodes: List[str]):
        if not nodes:
            raise NoNodesAvailableError("e necessario pelo menos um no")
        self._node_loads: Dict[str, float] = {node: 0.0 for node in nodes}
        self._shard_assignment: Dict[str, str] = {}
        self._shard_weights: Dict[str, float] = {}

    def _least_loaded_node(self) -> str:
        if not self._node_loads:
            raise NoNodesAvailableError("nenhum no disponivel no cluster")
        return min(self._node_loads, key=self._node_loads.get)

    def add_shard(self, shard_id: str, weight: float) -> str:
        if shard_id in self._shard_assignment:
            raise DuplicateShardError(f"shard '{shard_id}' ja esta atribuido")

        node = self._least_loaded_node()
        self._shard_assignment[shard_id] = node
        self._shard_weights[shard_id] = weight
        self._node_loads[node] += weight
        return node

    def node_load(self, node: str) -> float:
        if node not in self._node_loads:
            raise UnknownNodeError(f"no desconhecido: '{node}'")
        return self._node_loads[node]

    def shards_on(self, node: str) -> List[str]:
        if node not in self._node_loads:
            raise UnknownNodeError(f"no desconhecido: '{node}'")
        return [shard_id for shard_id, assigned_node in self._shard_assignment.items() if assigned_node == node]

    def _move_shard(self, shard_id: str, target_node: str) -> None:
        current_node = self._shard_assignment[shard_id]
        weight = self._shard_weights[shard_id]
        self._node_loads[current_node] -= weight
        self._node_loads[target_node] += weight
        self._shard_assignment[shard_id] = target_node

    def add_node(self, node: str) -> List[str]:
        """Adiciona um novo no ao cluster e rebalanceia, movendo shards
        dos nos mais carregados para o novo no ate que a carga media
        seja alcancada ou nao haja mais shards faceis de mover. Retorna
        a lista de ids de shards que foram movidos."""
        if node in self._node_loads:
            raise ValueError(f"no '{node}' ja existe no cluster")
        self._node_loads[node] = 0.0

        target_average = sum(self._node_loads.values()) / len(self._node_loads)
        moved_shards = []

        while self._node_loads[node] < target_average:
            most_loaded_node = max(self._node_loads, key=self._node_loads.get)
            if most_loaded_node == node:
                break

            candidates = sorted(self.shards_on(most_loaded_node), key=lambda sid: self._shard_weights[sid])
            if not candidates:
                break

            shard_to_move = candidates[0]
            self._move_shard(shard_to_move, node)
            moved_shards.append(shard_to_move)

        return moved_shards

    def remove_node(self, node: str) -> List[str]:
        """Remove um no do cluster, redistribuindo seus shards para os
        nos restantes (sempre para o menos carregado primeiro). Retorna
        a lista de ids de shards redistribuidos."""
        if node not in self._node_loads:
            raise UnknownNodeError(f"no desconhecido: '{node}'")
        if len(self._node_loads) == 1:
            raise NoNodesAvailableError("nao e possivel remover o ultimo no restante do cluster")

        shards_to_redistribute = self.shards_on(node)
        del self._node_loads[node]

        for shard_id in shards_to_redistribute:
            target_node = self._least_loaded_node()
            weight = self._shard_weights[shard_id]
            self._node_loads[target_node] += weight
            self._shard_assignment[shard_id] = target_node

        return shards_to_redistribute

    def load_variance(self) -> float:
        loads = list(self._node_loads.values())
        return max(loads) - min(loads)

    def total_load(self) -> float:
        return sum(self._node_loads.values())
