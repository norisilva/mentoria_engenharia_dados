# Desafios - Mentoria Dados

### Desafio 1: Ingestão Absoluta e o Motor Spark (Camada Bronze)

**Objetivo:** Sair do modelo de arquivos locais e isolados e criar a primeira estrutura de um Data Lakehouse utilizando PySpark e Delta Lake, garantindo tipagem rígida sem depender de inferência automática.

#### Passo 0: Obtenção e Carga dos Dados (Estudante)

1. **Onde baixar:** Acesse o Kaggle no dataset público [Formula 1 World Championship (1950-Atual)](https://www.kaggle.com/datasets/rohanrao/formula-1-world-championship-1950-2020).
2. **Arquivos necessários:** Faça o download do arquivo `.zip` completo, descompacte-o em sua máquina local e separe apenas três arquivos: `drivers.csv`, `races.csv` e `lap_times.csv`.
3. **Carga na Nuvem:**
* *Se usar Databricks:* Vá em *Catalog* -> *Add Data* -> *Upload volumes* (ou use o DBFS da conta Community) e crie uma pasta chamada `/raw/f1/`. Faça o upload dos 3 arquivos para lá.
* *Se usar Microsoft Fabric:* Crie um *Lakehouse* no seu Workspace. Na seção *Files* (lado esquerdo), crie uma pasta chamada `raw` e, dentro dela, `f1`. Faça o upload dos 3 arquivos usando a interface de upload do Fabric.



#### Instruções de Execução Técnica

* **Notebook:** `01_ingestion_bronze.ipynb`
* **Especificação do Schema:** Você **não** deve utilizar `inferSchema=True`. Crie uma estrutura `StructType` explicitando os tipos de cada coluna (ex: `driverId` como Integer, `dob` como Date, etc.).
* **Padronização:** Renomeie todas as colunas para o padrão corporativo *snake_case* (ex: de `driverRef` para `driver_ref`).
* **Metadados:** Adicione uma coluna calculada chamada `ingestion_timestamp` contendo a data e hora exata da carga (utilize `current_timestamp()`).
* **Gravação:** Salve os três DataFrames resultantes no formato **Delta Lake** na pasta ou catálogo correspondente à camada Bronze.

```mermaid
graph LR
    subgraph "Passo 0: Origem"
        K[Kaggle F1 Dataset] -->|Download .zip| L[Drivers / Races / Lap Times]
    end
    subgraph "Ambiente de Nuvem"
        L -->|Upload Manual| DM[Databricks Volume / Fabric Files]
        DM --> Notebook[PySpark: Schema Rígido + snake_case]
        Notebook --> Bronze[(Delta Lake: Camada Bronze)]
    end

```

---

### Desafio 2: Arquitetura Medalhão e Cruzamentos (Camadas Prata e Ouro)

**Objetivo:** Transformar dados brutos em tabelas relacionais limpas (Prata) e, em seguida, consolidar métricas de alto valor para o negócio (Ouro), orquestrando o fluxo de ponta a ponta.

#### Passo 0: Obtenção e Carga dos Dados (Estudante)

1. **Arquivos adicionais:** Volte ao mesmo arquivo `.zip` baixado no Desafio 1 e separe os arquivos `results.csv` e `constructors.csv`.
2. **Carga na Nuvem:** Faça o upload desses dois novos arquivos para a mesma pasta `/raw/f1/` criada anteriormente e repita o processo de ingestão do Desafio 1 para salvá-los também na camada Bronze como tabelas Delta.

#### Instruções de Execução Técnica

1. **Construção da Camada Prata (`02_transform_silver.ipynb`):**
* Leia os dados da camada Bronze (`drivers`, `races`, `lap_times`, `results`, `constructors`).
* Realize os cruzamentos (*joins*) necessários utilizando as chaves relacionais.
* Elimine colunas duplicadas geradas pelos joins e substitua valores textuais vazios ou nulos antigos (como o caractere `\N` padrão desse dataset) por valores `NULL` nativos do Spark.
* Salve a tabela consolidada na camada Prata com o nome `f1_silver_race_results`.


2. **Construção da Camada Ouro (`03_aggregate_gold.ipynb`):**
* Leia a tabela da camada Prata.
* Crie uma agregação de negócio complexa: calcule o **ritmo médio de corrida (average lap time em milissegundos)** e a **velocidade máxima atingida** por piloto, filtrando especificamente por circuitos historicamente exigentes (ex: *Bahrain International Circuit* ou *Marina Bay Street Circuit* em Singapura), agrupados por ano da temporada e escuderia (constritor).
* Salve o resultado na camada Ouro como `f1_gold_driver_performance_metrics`.


3. **Orquestração:** Crie um Job/Workflow (no Databricks ou Data Factory do Fabric) que execute os notebooks em sequência: Ingestão Bronze -> Transformação Prata -> Agregação Ouro.

```mermaid
graph TD
    subgraph "Camada Bronze"
        B1[(Delta Bronze)]
    end
    subgraph "Camada Prata"
        B1 --> N1[Notebook Prata: Joins & Tratamento de Nulos]
        N1 --> S1[(Delta Prata: f1_silver_race_results)]
    end
    subgraph "Camada Ouro"
        S1 --> N2[Notebook Ouro: Filtros Locais & Agregações de Ritmo]
        N2 --> G1[(Delta Ouro: f1_gold_driver_performance_metrics)]
    end

```

---

### Desafio 3: Engenharia do Caos e Resiliência

**Objetivo:** Romper o cenário controlado. Utilizar a experiência de diagnóstico e suporte técnico para identificar por que um pipeline de produção falhou, mitigar o erro e garantir a resiliência do fluxo de dados.

#### Passo 0: Obtenção e Sabotagem dos Dados (Mentor / Estudante)

1. Abra o arquivo original `lap_times.csv` localmente em um editor de texto ou via script Python simples.
2. **Injete duas falhas na metade do arquivo:** * Crie uma nova coluna chamada `tyre_compound` contendo texto (ex: "Soft") apenas em algumas linhas.
* Na coluna `milliseconds` (que deveria ser inteira), insira palavras textuais como "CORRUPTED" ou "MISSING" em cerca de 20 registros.


3. Substitua o arquivo antigo na pasta `/raw/f1/` por este arquivo modificado e execute o pipeline.

#### Instruções de Execução Técnica

* **O Incidente:** O pipeline vai falhar violentamente na primeira execução devido à quebra de contrato de schema na coluna de milissegundos e ao aparecimento de uma nova coluna inesperada.
* **A Resolução:**
1. **Diagnóstico:** Ela deve ler a pilha de erro do Spark (*Stack Trace*), identificar a linha exata e a causa raiz do problema, documentando isso no formato de um mini-RCA.
2. **Evolução de Schema:** Modificar a gravação do Delta Lake para aceitar a nova coluna de compostos de pneu de forma segura usando a propriedade `.option("mergeSchema", "true")`.
3. **Quarentena (Data Quality):** Implementar uma verificação com PySpark. Registros onde a coluna de tempo não puder ser convertida para inteiro de forma limpa devem ser isolados e gravados em uma tabela Delta separada chamada `f1_bronze_lap_times_quarantine`, permitindo que o restante das milhões de linhas válidas continue processando até a camada Ouro sem interromper o negócio.



```mermaid
graph TD
    A[Arquivo lap_times.csv Sabotado] --> B(Execução do Pipeline)
    B -->|Falha Crítica de Schema| C[Diagnóstico nos Logs do Spark]
    C --> D{Tratamento de Exceção no Código}
    D -->|Se Dado For Válido + Nova Coluna| E[(Delta Lake com mergeSchema)]
    D -->|Se Dado Estiver Corrompido| F[(Tabela Delta de Quarentena)]

```


#### Instruções de Execução Técnica

* **Exportação do Código:** Exportar os notebooks desenvolvidos no Databricks/Fabric como arquivos de código limpo `.py` ou `.ipynb` e organizá-los nas pastas corretas do repositório.
* **O README Perfeito:** O documento principal do GitHub não pode ser resumido. Ele deve conter:
1. **Escopo do Projeto:** Explicação do uso do domínio da Fórmula 1 para simulação de cargas relacionais em larga escala.
2. **Desenho de Arquitetura:** Inclusão dos diagramas visuais demonstrando o fluxo de dados entre as camadas Bronze, Prata e Ouro.
3. **Dicionário de Dados:** Uma tabela markdown documentando o schema final da tabela Ouro (`f1_gold_driver_performance_metrics`), detalhando o que cada métrica agregada representa.
4. **Destaque de Engenharia de Confiabilidade:** Um link direto para o documento de RCA criado no Desafio 3. Ela deve explicar textualmente como usou sua fundação de 5 anos resolvendo problemas críticos de infraestrutura corporativa para projetar um pipeline resiliente a falhas na nuvem.



```mermaid
graph LR
    subgraph "Vitrine GitHub"
        R[README.md Profissional]
        C[Código PySpark Estruturado]
        D[RCA de Incidentes de Produção]
    end
    R --> Recrutador[Análise do RH: Organização]
    C --> TechLead[Análise Técnica: Código Limpo e Padrões]
    D --> TechLead

```