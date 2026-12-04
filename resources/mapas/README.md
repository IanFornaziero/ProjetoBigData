# Malha estadual simplificada

`ufs.geojson.gz` contém a resposta oficial IBGE compactada, com os 27 estados identificados por `properties.codarea`. O arquivo `ufs.fonte.json` registra a URL completa, o instante de download e o hash SHA-256 do GeoJSON descompactado.

É uma geometria usada somente no desenho dos mapas, sem integração de cadastro municipal. O notebook 04 inclui uma cópia para não depender da API durante a geração das visualizações.
