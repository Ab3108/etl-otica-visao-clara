Pipeline ETL Multicanal — Ótica Visão Clara 
Pipeline de engenharia de dados desenvolvido no Databricks utilizando PySpark, Delta Lake e Unity Catalog seguindo a arquitetura Medallion (Bronze, Silver e Gold) para ingestão, padronização, deduplicação, validação de qualidade, governança e agregação analítica de vendas multicanal (loja física e aplicativo). 
Autor: Abraham Vasquez Soares 
Matrícula: [INSERIR MATRÍCULA] 
Catálogo / Schema: otica_visao_clara.projeto_final 
  
Arquitetura do Projeto 
None 
Volume Unity Catalog (/Volumes/otica_visao_clara/projeto_final/dados/entrada) 
   │ 
   ▼  [01_bronze.py] Auto Loader (cloudFiles) + _metadata.file_path 
Camada Bronze (5 tabelas Delta brutas) 
   │ 
   ▼  [02_silver.py] Tipagem, deduplicação, chave surrogate (SHA-256) e MERGE INTO 
Camada Silver (3 tabelas limpas + 1 tabela de quarentena) 
   │ 
   ▼  [03_qualidade.py] Verificações automatizadas (NULLs, duplicatas e valores > 
0) 
Validação de Qualidade 
   │ 
   ▼  [04_gold.py] Agregações de negócio (faturamento diário/canal e gasto por cliente) Camada Gold (2 tabelas analíticas) 
 
Estrutura do Repositório 
Arquivo 	Descrição 
01_bronze.py 	Ingestão incremental via Auto Loader 
(cloudFiles) dos arquivos CSV da pasta de entrada para 5 tabelas Delta na camada Bronze. 
Arquivo 	Descrição 
02_silver.py 	Limpeza, conversão de tipos, padronização de texto, geração de cliente_sk via SHA-256, separação de registros inválidos para quarentena e carga idempotente via MERGE INTO. 
03_qualidade.py 	Portão de qualidade automatizado que valida ausência de chaves nulas, unicidade por item_id e valores financeiros estritamente positivos. 
04_gold.py 	Construção das tabelas analíticas gold_faturamento_dia (receita por dia e canal) e gold_gasto_cliente (ranking e ticket médio por cliente). 
Pipeline_Otica_Visao_Clara.yaml 	Definição declarativa do Databricks Workflow (Job Pipeline_Otica_Visao_Clara) com 4 tarefas encadeadas e agendamento diário às 02:00 AM (America/Fortaleza). 
Relatorio_Tecnico_Otica_Visao_Clara.
pdf 	Relatório técnico completo com arquitetura, regras de negócio, métricas de execução, governança e evidências visuais. 
  
Tabelas Criadas (otica_visao_clara.projeto_final) 
●	Camada Bronze (5 tabelas): vendas_loja_bronze, vendas_app_bronze, produtos_bronze, clientes_loja_bronze, clientes_app_bronze 
●	Camada Silver (4 tabelas): produtos_silver, clientes_silver, vendas_silver, vendas_quarentena 
●	Camada Gold (2 tabelas): gold_faturamento_dia, gold_gasto_cliente 
  
Governança e Segurança (LGPD) 
●	Metadados e Classificação: Tabelas documentadas no Unity Catalog com descrições de negócio e tags (camada: bronze/silver/gold e sensivel: pii na clientes_silver). 
●	Proteção de Dados Sensíveis (Column Masking): Função SQL mascarar_cpf aplicada à coluna cpf de clientes_silver, exibindo apenas os dois últimos dígitos (***.***.***-XX) e preservando o vínculo analítico via hash anônimo cliente_sk. 
  
Resultados Consolidados 
●	Registros válidos consolidados (vendas_silver): 46 itens de venda 
●	Registros isolados (vendas_quarentena): 5 registros inconsistentes 
●	Clientes únicos deduplicados (clientes_silver): 10 clientes 
●	Faturamento total (gold_faturamento_dia): R$ 21.537,90 
