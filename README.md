# Weighted Shard Balancer

Distribui shards de peso variavel (ex: tamanho em bytes, taxa de
requisicoes) entre nos de um cluster, mantendo a carga total por no o
mais equilibrada possivel — diferente de um particionador por faixa de
chaves, aqui o algoritmo decide dinamicamente em qual no colocar e para
onde mover cada shard, visando minimizar o desequilibrio de CARGA, nao
apenas a quantidade de shards por no.

## Funcionalidades

- `add_shard(shard_id, weight)`: atribui um novo shard ao no com menor
  carga atual (heuristica gulosa, semelhante ao algoritmo LPT).
- `add_node(node)`: adiciona um no ao cluster e move shards dos nos mais
  carregados para o novo no ate aproximar a carga media, retornando os
  shards movidos.
- `remove_node(node)`: remove um no, redistribuindo seus shards para os
  nos restantes (sempre para o menos carregado primeiro).
- `node_load`, `shards_on`, `load_variance`, `total_load`: introspeccao
  do estado de balanceamento do cluster.

## Problema resolvido

Em sistemas particionados onde os shards tem tamanhos (ou taxas de
acesso) muito diferentes entre si, distribuir shards por contagem
simples ("cada no recebe o mesmo numero de shards") pode deixar um no
sobrecarregado se ele por acaso recebeu os shards maiores, enquanto
outro no fica ocioso com shards pequenos. Balancear por CARGA PONDERADA
em vez de contagem resolve isso, e o problema se repete sempre que o
cluster muda de tamanho: adicionar um no so ajuda se a carga existente
for redistribuida para ele, e remover um no exige realocar sua carga
sem simplesmente dobrar a carga de um unico no vizinho.

## Arquitetura

- `src/shard_balancer/balancer.py` — `WeightedShardBalancer`: mantem um
  dicionario de carga por no e a atribuicao shard->no; `add_node` move
  iterativamente o shard mais leve do no mais carregado para o novo no
  ate a carga media ser alcancada, uma aproximacao gulosa que funciona
  bem quando ha varios shards pequenos, mas e limitada quando a carga de
  um no esta concentrada em poucos shards grandes.

## Instalacao

```powershell
pip install -r requirements.txt
```

## Uso

```python
from shard_balancer.balancer import WeightedShardBalancer

balancer = WeightedShardBalancer(nodes=["no-1", "no-2", "no-3"])
balancer.add_shard("shard-usuarios-us", weight=120)
balancer.add_shard("shard-usuarios-eu", weight=80)

balancer.add_node("no-4")  # rebalanceia automaticamente ao escalar o cluster
shards_movidos = balancer.remove_node("no-2")  # redistribui ao remover um no
```

## Testes

```powershell
pytest -v
```

12 testes cobrindo distribuicao inicial entre nos, selecao do no menos
carregado, conservacao da carga total ao adicionar/remover nos,
redistribuicao ao remover um no, erro ao remover o ultimo no, shard
duplicado, no desconhecido e reducao de variancia de carga ao adicionar
um no em um cenario com shards de granularidade fina.

## Limitacoes conhecidas

- A heuristica gulosa funciona bem com muitos shards pequenos, mas e
  limitada quando a carga de um no esta concentrada em poucos shards
  muito grandes (mover um unico shard grande pode apenas deslocar o
  desequilibrio, em vez de reduzi-lo).
- Nao reavalia periodicamente o cluster inteiro para um rebalanceamento
  otimo global; as decisoes sao sempre locais e incrementais a cada
  operacao.

## Licenca

MIT
