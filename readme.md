# Olist Data Platform — Análise de desempenho e experiência de entrega

Projeto acadêmico desenvolvido na Pós Tech de Data Analytics da FIAP, utilizando dados históricos do e-commerce brasileiro disponibilizados pela Olist.

O projeto reúne ingestão, tratamento, modelagem e visualização de dados para apoiar decisões sobre crescimento comercial, eficiência logística e experiência do cliente.

A solução utiliza Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks e Power BI. Os resultados são apresentados em um dashboard e em uma apresentação executiva com uma proposta de melhoria operacional.

> Os dados analisados são históricos, de 2016 a 2018. As recomendações são propostas acadêmicas e não representam ações implementadas ou resultados atuais da Olist.

## Objetivo de negócio

Responder à seguinte pergunta:

**Como sustentar o crescimento das vendas com entregas mais confiáveis?**

A análise busca:

- Acompanhar a evolução dos pedidos e dos pagamentos.
- Identificar mudanças no valor médio por pedido.
- Avaliar o cumprimento dos prazos de entrega.
- Acompanhar a avaliação dos clientes.
- Apoiar a priorização de melhorias operacionais.
- Transformar os resultados em uma proposta de ação para a gestão.

## Arquitetura da solução

```mermaid
flowchart LR
    A["Arquivos CSV Olist"] --> B["ADLS — Landing"]
    B --> C["Data Factory"]
    C --> D["Bronze — Parquet"]
    D --> E["Databricks — Silver"]
    E --> F["Databricks — Gold"]
    F --> G["SQL Warehouse"]
    G --> H["Power BI"]
```

O Unity Catalog organiza as tabelas e suas permissões de acesso.

O SQL Warehouse fornece capacidade de consulta às tabelas do Databricks. Ele não exige uma nova cópia dos dados da camada Gold para disponibilizá-los ao Power BI.

### Tecnologias utilizadas

| Tecnologia | Papel no projeto |
|---|---|
| Azure Data Lake Storage Gen2 | Armazenamento dos arquivos e dados do projeto |
| Azure Data Factory | Orquestração da ingestão e conversão dos arquivos |
| Azure Databricks | Processamento e transformação dos dados |
| PySpark e SQL | Implementação dos tratamentos e consultas |
| Unity Catalog | Organização e controle de acesso aos dados |
| Delta Lake | Armazenamento das tabelas tratadas e analíticas |
| Databricks SQL Warehouse | Consulta das tabelas para consumo analítico |
| Power BI | Modelo semântico, indicadores e dashboards |
| GitHub | Versionamento e colaboração |
| PowerPoint | Apresentação executiva dos resultados |

## Origem dos dados

O projeto utiliza o **Brazilian E-Commerce Public Dataset by Olist**.

Fonte:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

O conjunto contém informações sobre pedidos, clientes, vendedores, produtos, pagamentos, avaliações e localização.

### Tabelas registradas na Bronze

As contagens abaixo correspondem à carga inicial validada no projeto.

| Tabela | Quantidade de registros |
|---|---:|
| `customers` | 99.441 |
| `geolocation` | 1.000.163 |
| `order_items` | 112.650 |
| `order_payments` | 103.886 |
| `order_reviews` | 99.224 |
| `orders` | 99.441 |
| `products` | 32.951 |
| `sellers` | 3.095 |
| `category_translation` | 71 |

As tabelas possuem diferentes granularidades. Um pedido pode conter vários itens, pagamentos ou avaliações. Essas diferenças precisam ser consideradas nos relacionamentos e cálculos para evitar duplicações.

## Organização das camadas

### Landing — recebimento dos arquivos

Armazena os arquivos CSV utilizados como entrada da ingestão.

Caminho utilizado:

```text
abfss://datalake@stolistfiapdev02.dfs.core.windows.net/landing/olist/
```

### Bronze — preservação e catalogação

A camada Bronze disponibiliza os dados de origem em Parquet, preservando sua estrutura para permitir rastreabilidade e novos processamentos.

A ingestão foi organizada no pipeline:

```text
pl_olist_landing_to_bronze
```

Fluxo implementado:

1. `gm_listar_arquivos_olist`: lista os arquivos disponíveis.
2. `flt_apenas_csv`: seleciona os arquivos CSV.
3. `fe_processar_csv`: percorre os arquivos selecionados.
4. `cp_csv_para_parquet`: converte e grava cada arquivo no destino.

Os datasets são parametrizados para reutilizar a mesma lógica de processamento entre os arquivos.

No Unity Catalog, as tabelas estão organizadas em:

```text
olist_dev.bronze
```

### Silver — tratamento dos dados

A camada Silver reúne os dados tratados para uso analítico.

O notebook Bronze → Silver concentra as regras de transformação e as validações aplicadas a cada entidade, incluindo os ajustes de tipos, padronizações e verificações implementados no código.

As regras devem ser consultadas no notebook para compreender o tratamento específico de cada tabela.

Localização lógica:

```text
olist_dev.silver
```

### Gold — modelagem para análise

A camada Gold organiza os dados em fatos e dimensões, facilitando a construção dos indicadores e o consumo pelo Power BI.

Localização lógica:

```text
olist_dev.gold
```

| Tipo | Tabela | Finalidade |
|---|---|---|
| Dimensão | `dcalendario` | Análises por período |
| Dimensão | `dcliente` | Contexto dos clientes |
| Dimensão | `dlocalidade` | Análises geográficas |
| Dimensão | `dproduto` | Contexto de produtos e categorias |
| Dimensão | `dvendedor` | Contexto dos vendedores |
| Fato | `f pedidos`* | Análise dos pedidos |
| Fato | `fvendas` | Análise dos itens vendidos |
| Fato | `fpagamentos` | Análise dos pagamentos |
| Fato | `fentregas` | Análise dos prazos e atrasos |
| Fato | `favaliacoes` | Análise das avaliações |

*O nome técnico da tabela de pedidos é `fpedidos`, sem espaço.

A separação das tabelas fato preserva os diferentes níveis de detalhe dos eventos e reduz o risco de multiplicação indevida de valores.

## Indicadores e critérios de análise

O dashboard reúne indicadores de:

- Quantidade de pedidos.
- Valores de pagamentos.
- Valor médio por pedido.
- Valores dos produtos vendidos.
- Taxa de atraso.
- Prazo médio de entrega.
- Avaliação dos clientes.
- Distribuição por período, produto, vendedor e localização.

### Cuidados de interpretação

**Pagamentos não equivalem ao lucro da Olist.**

Os pagamentos representam valores registrados nas transações. Não devem ser interpretados como receita líquida da plataforma, comissão ou margem.

**Valores de produtos e pagamentos são medidas diferentes.**

Para análises aditivas por categoria, deve-se utilizar a medida de valor dos produtos correspondente aos itens. O pagamento integral de um pedido com várias categorias não deve ser atribuído integralmente a cada uma delas.

**A taxa de atraso utiliza entregas válidas.**

O cálculo considera pedidos entregues com as informações necessárias para comparar a entrega efetiva com a data prometida. O denominador desse indicador é diferente da quantidade total de pedidos.

**A avaliação geral possui seu próprio universo.**

Ela não deve ser interpretada automaticamente como a avaliação apenas dos pedidos atrasados ou apenas das entregas válidas.

**Comparações devem utilizar períodos equivalentes.**

O diagnóstico executivo compara janeiro a julho de 2018 com janeiro a julho de 2017.

## Principais resultados do diagnóstico executivo

| Indicador | Jan–jul/2017 | Jan–jul/2018 |
|---|---:|---:|
| Pedidos | 18.637 | 47.479 |
| Pagamentos registrados | R$ 2.994.625,80 | R$ 7.672.308,52 |
| Valor médio por pedido | R$ 160,68 | R$ 161,59 |
| Entregas válidas | 17.804 | 46.426 |
| Entregas atrasadas | 647 | 3.685 |
| Taxa de atraso | 3,63% | 7,94% |
| Prazo médio de entrega | 12,47 dias | 12,67 dias |
| Avaliação geral | 4,11 | 4,07 |

No período comparado:

- Os pagamentos cresceram aproximadamente **156,2%**.
- A quantidade de pedidos cresceu aproximadamente **154,8%**.
- O valor médio por pedido avançou aproximadamente **0,6%**.
- A taxa de atraso aumentou aproximadamente **4,3 pontos percentuais**.

O crescimento ocorreu principalmente pelo aumento da quantidade de pedidos, acompanhado de piora no cumprimento dos prazos de entrega.

Esses resultados indicam uma prioridade de investigação operacional. Isoladamente, não comprovam que o crescimento causou os atrasos.

## Proposta de melhoria operacional

A apresentação executiva propõe um piloto de **90 dias em duas rotas prioritárias**, liderado por Operações e apoiado por Comercial, Finanças e Atendimento.

### Dias 1 a 15 — Diagnóstico

- Selecionar as rotas pelo volume de atrasos e impacto no cliente.
- Separar o tempo de preparação do tempo de transporte.
- Levantar custos, parceiros logísticos e disponibilidade de estoque.
- Estabelecer a referência de comparação antes da intervenção.
- Preservar o prazo originalmente prometido na avaliação dos resultados.

### Dias 16 a 60 — Intervenção

A solução depende da causa identificada:

- Para atrasos na preparação: organizar horários de expedição e coleta com os vendedores.
- Para atrasos no transporte: testar outro parceiro ou estoque regional terceirizado para produtos de demanda recorrente.
- Para comunicação com o cliente: acompanhar pedidos em risco e informar possíveis atrasos antes do vencimento do prazo.

### Dias 61 a 90 — Avaliação

- Comparar as rotas tratadas com rotas semelhantes sem intervenção.
- Medir atraso, prazo e custo por pedido.
- Acompanhar margem, cancelamentos e pedidos ainda não entregues.
- Ampliar a iniciativa somente com evidência suficiente de melhoria e retorno.

Caso não haja entregas concluídas em quantidade suficiente, a avaliação deve ser estendida antes da decisão de expansão.

### Metas propostas

- Taxa de atraso de até **5%**.
- Prazo médio de entrega de até **10 dias**.
- Avaliação dos clientes de pelo menos **4,2**, como indicador de acompanhamento.
- Custos dentro do orçamento aprovado.
- Preservação da margem.

Essas metas são propostas gerenciais, sujeitas à viabilidade e à referência de cada rota. Não representam resultados já alcançados.

Como ilustração, uma taxa de atraso de 5% sobre as 46.426 entregas válidas do período de 2018 representaria aproximadamente **1.364 entregas atrasadas a menos**. Esse cenário não é uma previsão do piloto nem uma estimativa de receita recuperada.

### Referência de mercado

A proposta utiliza como referência a regionalização logística da Amazon nos Estados Unidos em 2023, aproximando produtos dos clientes e ampliando a capacidade de entrega rápida.

A empresa divulgou uma redução superior a US$ 0,45 por unidade no custo de atendimento americano, como resultado de um conjunto de melhorias operacionais.

O caso fundamenta o princípio de reduzir distâncias e etapas. Seus resultados não são transferidos automaticamente para a Olist.

Fonte:
https://www.aboutamazon.com/news/company-news/amazon-ceo-andy-jassy-2023-letter-to-shareholders

## Estrutura do repositório

| Caminho | Conteúdo |
|---|---|
| `adf/` | Definições dos recursos do Azure Data Factory |
| `databricks/notebooks/01_bronze_to_silver.py` | Tratamentos e validações da Silver |
| `databricks/notebooks/02_silver_to_gold.py` | Construção e validações da Gold |
| `databricks/README.md` | Orientações específicas dos notebooks, quando disponível |
| `powerbi/` | Arquivo do dashboard Power BI |
| `apresentacao/` | Apresentação executiva do projeto |
| `README.md` | Documentação geral |

## Como executar

### Pré-requisitos

- Acesso a uma assinatura Azure e aos recursos necessários.
- Azure Data Lake Storage Gen2 configurado.
- Azure Data Factory com acesso ao armazenamento.
- Workspace Databricks com Unity Catalog.
- Credencial de armazenamento e localização externa configuradas.
- Permissões sobre o catálogo, schemas e tabelas utilizados.
- Computação compatível para os notebooks.
- SQL Warehouse disponível para consulta pelo Power BI.
- Power BI Desktop para abrir e atualizar o dashboard.

Os nomes de recursos deste projeto são referências do ambiente utilizado. Para reproduzir a solução em outro ambiente, ajuste conexões, caminhos, catálogo e permissões.

### Ordem de execução

1. Disponibilizar os arquivos CSV na Landing.
2. Executar o pipeline `pl_olist_landing_to_bronze`.
3. Registrar e validar as tabelas da Bronze no Unity Catalog.
4. Executar o notebook `01_bronze_to_silver`.
5. Conferir os testes e resultados da Silver.
6. Executar o notebook `02_silver_to_gold`.
7. Conferir os testes e resultados da Gold.
8. Configurar a conexão do Power BI com o SQL Warehouse.
9. Atualizar o dashboard e validar os indicadores.

Antes de executar novamente os notebooks, confira os modos de gravação utilizados. Operações de substituição podem recriar tabelas ou sobrescrever dados existentes.

### Acesso pelo Power BI

A conexão utiliza as informações do SQL Warehouse:

- Server Hostname.
- HTTP Path.
- Autenticação autorizada no ambiente.

O consumo analítico utiliza as tabelas de:

```text
olist_dev.gold
```

Ter acesso ao repositório não concede acesso ao Azure, ao Databricks ou aos dados. Essas permissões precisam ser atribuídas separadamente.

## Versionamento e colaboração

O desenvolvimento utiliza branches para separar alterações e Pull Requests para revisão antes da integração à `main`.

Fluxo recomendado:

1. Atualizar a branch `main`.
2. Criar uma branch para a atividade.
3. Implementar e validar as alterações.
4. Realizar commit e push.
5. Abrir um Pull Request.
6. Revisar e incorporar as alterações à `main`.

A branch `adf_publish` é utilizada pelos artefatos de publicação do Data Factory. Notebooks, arquivos de BI e apresentações devem seguir o fluxo normal de desenvolvimento.

O envio de código ao GitHub não executa os notebooks nem atualiza automaticamente as tabelas ou o dashboard.

## Segurança e governança

- Utilização de identidades gerenciadas para acesso ao armazenamento.
- Organização dos dados por catálogo e camada.
- Separação entre permissões de infraestrutura e permissões sobre os dados.
- Versionamento dos códigos de transformação.
- Validação das contagens e dos indicadores.
- Ausência de senhas, tokens e chaves de acesso no código versionado.

Arquivos PBIX podem conter dados importados. Antes de publicá-los, confirme que seu conteúdo pode ser compartilhado.

## Limitações e próximos passos

- A base é histórica e não descreve a operação atual da Olist.
- O conjunto disponível não contém todos os custos, margens, estoques e eventos de transporte necessários para calcular o retorno do piloto.
- A causa dos atrasos precisa ser investigada antes da escolha da intervenção.
- A análise de entregas concluídas deve ser complementada pelo acompanhamento de pedidos pendentes e vencidos.
- A atualização em outro ambiente depende de configuração das conexões e permissões.
- As recomendações operacionais ainda precisam ser executadas e avaliadas.

Possíveis evoluções:

- Automatizar a execução dos notebooks e suas dependências.
- Ampliar os testes de qualidade dos dados.
- Monitorar falhas e atualizações das cargas.
- Integrar custos e eventos das transportadoras.
- Detalhar os atrasos por etapa e rota.
- Avaliar os resultados do piloto com comparação controlada.

## Entregáveis

- Pipeline de ingestão no Azure Data Factory.
- Dados Bronze catalogados.
- Notebooks de tratamento da Silver.
- Modelagem analítica da Gold.
- Dashboard Power BI.
- Apresentação executiva.
- Proposta de melhoria operacional.
- Código e documentação versionados no GitHub.

## Autoria

Projeto desenvolvido por Enzo Zampiere, Victor Okada e Vitor Marques Silva, no contexto da Pós Tech FIAP em Data Analytics.

Os dados de origem pertencem aos respectivos responsáveis e devem ser utilizados conforme os termos de disponibilização do conjunto original.
