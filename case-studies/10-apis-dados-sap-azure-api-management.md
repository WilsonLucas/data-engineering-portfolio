# Case Study 10 — APIs de Dados de Manutenção SAP em Azure API Management

**Setor:** Corporativo de grande porte — energia (óleo e gás)
**Empregador:** Dataside (consultoria)
**Papel:** Engenheiro de Dados — desenho, geração e publicação das operações, ferramental de automação e correção para a esteira de qualidade
**Período:** Novembro a dezembro de 2026

---

## Setor e Perfil do Projeto

No mesmo ambiente do [Case 07](07-virtualizacao-sap-datasphere-databricks.md), sistemas consumidores precisavam ler dados de manutenção industrial (notas, ordens, status e equipamentos de SAP PM) por API, sem acesso direto ao lakehouse. A camada escolhida foi o Azure API Management corporativo: cada operação GET expõe uma view de uma camada de virtualização de dados, publicada como web service OData sobre a camada de dados curados.

A API já tinha operações criadas antes, com pequenas divergências entre elas. A demanda era criar novas operações seguindo o padrão das existentes, sem herdar as divergências, e fazê-las passar pela esteira de implantação de outro time, que aplica lint de especificação OpenAPI antes de promover.

---

## Problema

**Técnico:** Como criar operações novas numa API compartilhada de forma que cada uma siga exatamente o padrão das anteriores (rota, parâmetros de filtro e paginação, schema de resposta, exemplo, policy), sem clonar à mão e sem tocar nas operações que já estão em uso?

**Operacional:** As permissões eram restritas a parte dos objetos do API Management, e o gateway só responde dentro da rede do cliente, então nenhuma chamada de teste podia sair da máquina de desenvolvimento. E a esteira de implantação reprovou a API inteira na primeira rodada por erros de lint que vinham, em parte, de operações antigas.

---

## Stack Aplicada

| Componente | Tecnologia |
|------------|-----------|
| Gateway | Azure API Management (operações, policies, schemas, releases) |
| Acesso | Azure Resource Manager via `az rest` |
| Origem dos dados | Camada de virtualização com web service OData sobre a camada de dados curados |
| Especificação | OpenAPI exportada do API Management |
| Qualidade | Spectral (`spectral:oas`, regras do API Management e regras próprias do cliente) |
| Ferramental | Python: leitura, rascunho, gravação, remoção, correção de lint e atualização de exemplos |
| Teste de chamada | Postman, pelo engenheiro, na rede do cliente |

---

## Arquitetura

```
Camada de dados curados (manutenção SAP PM)
        │  view por operação, alias camelCase iguais aos da API
        ▼
Camada de virtualização (web service OData)
        │  backend registrado no API Management
        ▼
Azure API Management   operação GET + policy + schema + exemplo
        │  especificação OpenAPI exportada
        ▼
Esteira de implantação (outro time)   lint Spectral, deploy por ambiente
        │
        ▼
Sistemas consumidores
```

---

## Decisões Técnicas-Chave

### 1. Padrão escrito antes da primeira operação

Antes de criar qualquer operação, as operações existentes foram lidas pela API de gerenciamento e comparadas campo a campo. O resultado virou um documento de padrão, com as divergências antigas listadas como "não repetir". Toda operação nova é gerada a partir desse padrão; nenhuma é clonada de outra.

### 2. Ferramental em vez de portal

Cada passo virou um script com modo de simulação por padrão e `--aplicar` explícito: ler a API inteira para um retrato local, gerar o rascunho de uma operação a partir da especificação de campos, gravar, remover e atualizar exemplo. Antes de qualquer gravação, o script salva uma cópia da API, e depois confere que só mudou o que devia: operações e definições antigas iguais, policy da API intacta, operação gravada igual à gerada.

### 3. Lint local que reproduz a esteira

Depois da primeira reprovação (7 erros e 172 avisos), o lint da esteira foi reproduzido localmente, tanto sobre o retrato quanto sobre a especificação exportada de verdade. A correção foi feita em escopo mínimo, com aprovação do dono: 19 mudanças em 1 schema e 3 operações. A rodada seguinte da esteira passou, e os 3 endpoints novos responderam 200 no teste de chamada.

### 4. Referência de conteúdo definida antes de discutir valores

Uma das views tinha pares de colunas que pareciam redundantes numa base e diferentes em outra. Em vez de decidir pela base mais à mão, a referência de conteúdo foi fixada como a base analítica oficial, e a decisão anterior foi revertida por escrito quando a prova mostrou diferença em notas reais. Os exemplos das operações usam linhas de produção com dados de usuário mascarados.

### 5. Segredos fora de alcance por regra

Nenhum script lê ou grava segredos ou chaves de assinatura. As credenciais de cada cliente ficam isoladas, para não misturar contas na mesma máquina.

---

## Resultados Quantificados

| Métrica | Valor |
|---------|-------|
| Operações na API ao fim do ciclo | 21 |
| Operações novas publicadas | 3, testadas com resposta 200 depois da implantação |
| Operação obsoleta removida | 1, com as 11 definições de schema que só ela usava |
| Lint da esteira | De 180 problemas com 7 erros para 172 com 0 erros; nenhum aviso nas operações novas |
| Correção de lint | 19 mudanças em 1 schema e 3 operações, com cópia de segurança antes |
| Conferência após cada gravação | Operações e definições antigas iguais, policy sem mudança |

---

## Lições Aprendidas

**Clonar propaga defeito.** As divergências entre operações antigas nasceram de cópia de cópia. Gerar a partir de um padrão escrito é mais lento na primeira operação e mais rápido em todas as outras.

**Reproduzir o gate localmente muda a conversa.** Com o lint da esteira rodando na máquina, cada reprovação vira uma lista de correções com escopo e risco, em vez de tentativa e erro contra a esteira de outro time.

**Escrever com cópia e conferência.** Em uma API compartilhada, a pergunta depois de gravar não é "funcionou?", e sim "mudou só o que eu queria?". A conferência automática responde isso em segundos.
