# Ajustes dos gráficos e histórico completo

O problema do mapa era de geometria: a orientação dos contornos GeoJSON fazia o renderizador D3/Plotly preencher o exterior dos polígonos. A função de mapa orienta os anéis exteriores no sentido horário e os buracos no sentido contrário, sem alterar o arquivo original, e mantém o enquadramento do Brasil. Estados sem valor no recorte ficam cinza. Referência: [convenção de orientação do D3](https://d3js.org/d3-geo).

A visualização principal de aumento passa a abrir em **Ano anterior**: `100*(média atual/média anterior-1)`, apenas para anos consecutivos. A opção **Ano inicial** mantém `100*(média atual/média do primeiro ano selecionado-1)`. As duas usam a média simples entre UFs em painel comparável, com a quantidade de UFs no hover. O primeiro ano não tem variação anual quando o ano anterior não está no intervalo carregado. A comparação com o ano inicial continua disponível e o valor inicial é zero.

O mínimo de 30 observações era uma regra de exibição do painel, não prova de ausência de pesquisa. Foi substituído por **mínimo padrão 1**, ajustável na barra lateral. Contagens ficam visíveis no hover dos gráficos por bandeira e mapas. Uma média com um ou poucos registros pode ser mostrada, mas não tem a mesma representatividade de um grupo grande. A ausência de resultado pode decorrer de produto/unidade/período selecionado ou de registros não aptos; não autoriza afirmar que o estado não foi pesquisado.

O serviço inicial era uma amostra de 2018–2025. Para permitir o histórico completo sem carregar todos os fatos nos bancos, `spark/painel_historico.py` gera seis resumos da **Gold completa de 24.347.881 observações**, com grupos a partir de uma observação: anual, mensal, bandeira, compra, qualidade e boxplot de gasolina (quartis exatos e cercas). Preços usam os registros elegíveis; qualidade preserva as contagens do universo de entrada. Não se altera a Bronze/Silver/Gold nem se substituem os dados da etapa 4.

Os resumos são publicados em tabelas/coleções `painel_*` no mesmo PostgreSQL/Atlas, com índices e permissões de leitura. Somente após a validação nos dois bancos, `PAINEL_HISTORICO_COMPLETO=true` no `.env` faz o iniciador gravar `HISTORICO_COMPLETO=true` no secrets local e habilita 2004–2025 no painel. A configuração original continua disponível sem essa opção. O arquivo `2014/1` permanece excluído; 2014 contém apenas o segundo semestre e comparações anuais precisam considerar essa cobertura.

Procedimento de preparação, quando necessário e ainda sem tabelas `painel_*`:

```powershell
python benchmarks/executar_historico_painel.py
python servico/publicar_historico.py --pacote data/servico_historico/ID
```

Os dois comandos registram desempenho/sucesso/falha em `reports/parte2/historico_painel` e `reports/parte2/publicacao_historico`. O publicador recusa tabelas/coleções existentes e não apaga os dados anteriores. Se houver carga interrompida, revise os relatórios antes de repetir, para não misturar recortes. Os testes de desempenho anteriores continuam descrevendo a amostra da etapa 4, não os novos resumos completos.
