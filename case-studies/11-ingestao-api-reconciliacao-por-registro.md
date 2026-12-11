# Case Study 11 — Ingestão de API Externa com Reconciliação Registro a Registro

**Setor:** Setor público — agência de apoio a micro e pequenas empresas
**Empregador:** Consultoria de dados
**Papel:** Engenheiro de Dados — ingestão, camada Prata, validação contra a origem e interlocução técnica com o fornecedor da API
**Período:** Setembro a outubro de 2026, em produção desde setembro

---

## Setor e Perfil do Projeto

Os atendimentos presenciais a empresas passaram a ser registrados num aplicativo de visitas de um fornecedor externo, exposto por API REST com ambientes de homologação e produção. O lakehouse em Azure Synapse precisava receber esses atendimentos todos os dias, com a carga histórica vinda da homologação e a extração diária vinda de produção, e entregar uma camada Prata confiável para os datamarts de atendimento.

Este case fica no mesmo ambiente dos [Cases 03](03-homologacao-byte-a-byte.md) e [06](06-migracao-synapse-gcp-lakehouse.md).

---

## Problema

**Técnico:** Como provar que uma tabela Prata contém exatamente o que a API publica, quando a API não oferece contagem total, publica registros retroativamente, corrige registros sem sinalizar e mistura dois tipos de registro (atendimentos e mentorias) com estruturas diferentes no mesmo índice?

**Operacional:** O ambiente de produção do lake é somente leitura para o time; a promoção é feita pelo cliente pela esteira dele. Toda conferência em produção precisa ser por leitura, sem gravar nada.

---

## Stack Aplicada

| Componente | Tecnologia |
|------------|-----------|
| Plataforma | Azure Synapse Analytics (Spark pools), Delta Lake, Serverless SQL |
| Origem | API REST do fornecedor (índice, detalhes por dia e consulta por id) |
| Camadas | Landing (JSON), Bronze, Prata e tabela externa para o BI |
| Agendamento | Execução diária às 00:15, com watermark por data de integração |
| Validação | Python contra a API, OPENROWSET contra o lake de produção |
| Evidência para o fornecedor | Coleções Postman executadas com newman |
| CI/CD | Azure DevOps, promoção a produção pelo cliente |

---

## Arquitetura

```
API do fornecedor (homologação: histórico · produção: diário)
        │  índice mensal, detalhes por dia, consulta por id
        ▼
Landing (JSON por execução)
        ▼
Bronze (texto original preservado)
        ▼
Prata   72 colunas, 1 linha por atendimento, tipos de negócio
        ▼
Tabela externa no Serverless SQL   datamarts de atendimento e BI
```

---

## Decisões Técnicas-Chave

### 1. Três fontes de verdade, três conferências

A API tem três rotas que contam a mesma coisa de jeitos diferentes. A validação usou as três: o índice mês a mês para conferir ids, a rota de detalhes com uma linha por dia para obter o total diário, e a consulta por id para comparar conteúdo coluna a coluna. Nenhuma sozinha bastava; juntas, fecham volume, identidade e conteúdo.

### 2. Referência por período

O histórico até a virada veio da homologação e o diário veio de produção. A conferência seguiu a mesma divisão: cada dia foi comparado contra o ambiente de onde veio, pelo dia da data de integração em UTC, em 176 dias sem nenhuma diferença.

### 3. Bronze guarda o original

Um campo de custo chegou com texto livre ("Grátis", "R$ 0", "Sem custo", faixas de valor) em vez de número em 3.146 atendimentos. A Prata converte para decimal e o texto vira nulo; o Bronze guarda o valor original. O achado foi documentado com contagem por dia de integração, em vez de silenciosamente "corrigido".

### 4. Problemas da API provados, não descritos

Cada problema encontrado na API virou uma requisição de prova: mentorias publicadas retroativamente, cerca de 27,3 mil atendimentos publicados semanas depois da data de integração, registros corrigidos sem sinalização, ids que retornam 404, filtro por id ignorado. As 38 requisições foram entregues ao fornecedor como coleção Postman, executada com newman com 62 de 62 verificações aprovadas, sem credenciais e sem código ou nomes de tabela do cliente.

### 5. Mentoria como entidade própria

Mentorias apareciam no mesmo índice dos atendimentos, mas com estrutura e chave próprias. Em vez de forçar no mesmo schema, elas foram separadas da Prata de atendimentos e ganharam tratamento próprio, com a correção promovida a produção em outubro.

---

## Resultados Quantificados

| Métrica | Valor |
|---------|-------|
| Atendimentos na Prata, conferidos contra a API | 168.587, todos presentes no índice e nenhum fora dele |
| Dias conferidos por volume | 176, com zero dias de diferença |
| Estrutura | 71 campos da API mapeados, 72 colunas iguais em Bronze, Prata e tabela externa |
| Conteúdo por id | 473 registros comparados: 468 idênticos em todas as colunas, 5 com diferença explicada (custo em texto livre) |
| Reconciliação com o sistema de origem do cliente | 169.679 = 168.587 na Prata + 1.088 do dia seguinte + 4 ausentes da API |
| Problemas da API documentados com prova | 12, em coleção com 38 requisições e 62 verificações |

---

## Lições Aprendidas

**API sem contagem total pede triangulação.** Quando a origem não diz quanto tem, combine rotas que contam por caminhos diferentes. Se as três fecham, a dúvida acaba.

**Atraso de publicação parece perda de dado.** Boa parte dos "registros faltando" não estava faltando: ainda não tinha sido publicada. Separar atraso de perda mudou a conversa com o fornecedor.

**Prova reproduzível encurta a negociação.** Uma coleção que o fornecedor executa e vê falhar resolve em dias o que um e-mail descritivo leva semanas para resolver.
