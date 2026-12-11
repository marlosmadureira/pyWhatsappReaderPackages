# Plano: Fatiamento HTML por Seções
**Branch:** `Fatiamento_html`  
**Arquivo principal:** `pyMainV7.1_.py`

---

## Objetivo

Criar uma função `slice_sections(html)` que fatia o HTML bruto nas seções conhecidas **antes** de qualquer parser, eliminando a necessidade de `_def_patterns` / `ignored_patterns` dentro de cada `parse_dynamic_sentence_*`.

---

## Mapa de seções × marcadores conhecidos

| Chave          | Marcadores de início (variações conhecidas)                        | Para antes de...                        |
|----------------|--------------------------------------------------------------------|-----------------------------------------|
| `header`       | início do texto                                                    | primeira seção nomeada                  |
| `connectionInfo` | `Connection Info`, `Connection Information`                      | `Device Info`, `Device Information`     |
| `deviceInfo`   | `Device Info`, `Device Information`                                | `Address Book`, `Contacts`              |
| `addressBook`  | `Address Book Info`, `Contacts`                                    | `Emails`, `Registered Email`            |
| `emails`       | `Emails`, `Registered Email Addresses`                             | `Ip Addresses`, `Identifiers`           |
| `ipAddresses`  | `Ip Addresses`, `Ip Addresses Definition`                          | `Groups Info`, `Participating Groups`   |
| `groupsInfo`   | `Groups Info`, `Participating Groups`                              | `Small Medium Business`, `Web Info`, fim|
| `smallBusiness`| `Small Medium Business`                                            | `Web Info`, fim                         |
| `webInfo`      | `Web Info`                                                         | fim                                     |

> **Nota:** Cada marcador pode aparecer com sufixo `Definition` (bloco de ajuda) seguido do mesmo marcador sem sufixo (bloco de dados). O fatiador deve ignorar os blocos `Definition` e capturar apenas o bloco de dados.

---

## Estratégia de implementação

### Fase 1 — Criar `slice_sections()` isolada (sem tocar nos parsers)

**Arquivo novo:** `py_html_slicer.py`

```python
def slice_sections(html: str) -> dict[str, str | None]:
    """
    Recebe o HTML já convertido para texto (bsHtml).
    Retorna um dict com cada seção isolada, ou None se ausente.
    """
```

- A função usa uma lista ordenada de âncoras, cada uma com:
  - `key`: nome da chave no dict de saída
  - `patterns`: lista de regex alternativos para localizar o início
- Percorre o texto uma única vez, marcando posições de início de cada seção
- Fatia o texto entre posições consecutivas
- Remove o cabeçalho `Definition` de cada bloco antes de retornar

**Implementação interna:**
```python
SECTION_ANCHORS = [
    ("connectionInfo",  [r"Connection\s+Inf(?:ormation)?\s+"]),
    ("deviceInfo",      [r"Device\s+Inf(?:ormation)?\s+"]),
    ("addressBook",     [r"Address\s+Book\s+Info\s+", r"Contacts\s+"]),
    ("emails",          [r"Emails\s+", r"Registered\s+Email\s+Addresses\s+"]),
    ("ipAddresses",     [r"Ip\s+Addresses\s+"]),
    ("groupsInfo",      [r"Groups\s+Info\s+", r"Participating\s+Groups\s+"]),
    ("smallBusiness",   [r"Small\s+Medium\s+Business\s+"]),
    ("webInfo",         [r"Web\s+Info\s+"]),
]
```

- **Teste isolado:** criar `test_slicer.py` que roda contra 3–5 HTMLs reais e imprime os blocos → validação visual antes de qualquer integração

---

### Fase 2 — Validar com HTMLs reais (sem mudar parsers)

- Rodar `test_slicer.py` contra todos os HTMLs de referência disponíveis
- Verificar que cada seção esperada é capturada e não contamina outra
- Documentar variações encontradas e ajustar `SECTION_ANCHORS`
- **Critério de saída:** 100% dos HTMLs de referência com seções corretas

---

### Fase 3 — Integrar no `process()` (wrapper, sem quebrar parsers ainda)

Em `pyMainV7.1_.py`, dentro de `process()`, **antes** das chamadas de parser:

```python
sections = slice_sections(bsHtml)
```

- Os parsers continuam recebendo `bsHtml` completo (sem mudança)
- Adicionar log/debug comparando o bloco fatiado vs. resultado do parser
- **Objetivo:** detectar diferenças antes de migrar

---

### Fase 4 — Migrar parsers um a um

Ordem sugerida (do menos complexo ao mais complexo):

1. `parse_dynamic_sentence_small` → recebe `sections["smallBusiness"]`
2. `parse_dynamic_sentence_web` → recebe `sections["webInfo"]`
3. `parse_dynamic_sentence_emails` → recebe `sections["emails"]`
4. `parse_dynamic_sentence_ip_addresses` → recebe `sections["ipAddresses"]`
5. `parse_dynamic_sentence_device` → recebe `sections["deviceInfo"]`
6. `parse_dynamic_sentence_connection` → recebe `sections["connectionInfo"]`
7. `parse_dynamic_sentence_books` → recebe `sections["addressBook"]`
8. `parse_dynamic_sentence_groupNew` → recebe `sections["groupsInfo"]`

Cada migração:
- Passar `sections["chave"] or ""` ao parser
- Remover `_def_patterns` e `ignored_patterns` internos que se tornarem desnecessários
- Rodar comparação de saída antes/depois com os mesmos HTMLs

---

### Fase 5 — Limpeza final e testes de regressão

- Remover código de compatibilidade de debug (fase 3)
- Rodar conjunto completo de HTMLs de referência
- Comparar JSON de saída com baseline capturado antes da refatoração
- Documentar no `CLAUDE.md` as variações de marcadores conhecidas

---

## Salvaguardas

| Risco | Mitigação |
|-------|-----------|
| Marcador não encontrado → seção `None` | Parser deve checar `if section is None: return None` (já faz isso hoje com o resultado) |
| Nova variação de marcador no futuro | `SECTION_ANCHORS` centraliza tudo; uma linha resolve |
| Regressão em parser migrado | Baseline JSON gerado na fase 3 serve como oráculo |
| Fase incompleta na branch | Fases 1-3 são aditivas e não quebram nada; só fase 4 muda assinaturas |

---

## Arquivos afetados

- `py_html_slicer.py` — novo (fatiador + constantes)
- `test_slicer.py` — novo (testes de validação visual)
- `pyMainV7.1_.py` — `process()` e 8 parsers (fase 4)

---

## Critério de conclusão

- Todos os HTMLs de referência produzem JSON idêntico ao baseline
- Nenhum parser contém mais `_def_patterns` ou `ignored_patterns` para isolar seções
- `slice_sections()` tem cobertura de teste documentada
