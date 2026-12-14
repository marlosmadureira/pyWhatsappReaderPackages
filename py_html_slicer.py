"""
py_html_slicer.py
Fatia o texto bsHtml (HTML já convertido para string plana) nas seções
conhecidas do relatório WhatsApp, antes de qualquer parser.

Uso:
    from py_html_slicer import slice_sections
    sections = slice_sections(bsHtml)
    # sections["connectionInfo"] -> str com o bloco, ou None se ausente
"""

import re
from typing import Optional

# ---------------------------------------------------------------------------
# Âncoras de seção — ordem importa (primeira ocorrência no documento)
# Cada entrada: (chave, regex_de_inicio_do_cabecalho)
#
# O fatiador localiza cada âncora e usa a posição APÓS o cabeçalho da
# próxima âncora como ponto de corte.
#
# Padrão interno de cada regex:
#   - captura apenas o *cabeçalho* repetido (ex: "Connection Info Connection Info")
#   - variações conhecidas separadas por |
#   - \s+ entre palavras para tolerar espaços e quebras de linha
# ---------------------------------------------------------------------------

SECTION_ANCHORS: list[tuple[str, str]] = [
    # O fatiador localiza a âncora de cada seção e usa a posição do match
    # como ponto de corte (o bloco começa logo APÓS o match).
    # Cada âncora aponta para o início dos DADOS reais, após o bloco "Definition".
    #
    # Variações observadas em documentos reais:
    #   - "Connection Information Connection Connected From" (formato novo)
    #   - "Connection Info Connection Info Connected From"  (formato antigo)
    #   - "Device Information Device Information App Version" (formato novo, repete 2x)
    #   - "Device Info App Version" (formato antigo)
    (
        "connectionInfo",
        # "Connection Information Connection" é o cabeçalho repetido que marca o início dos dados.
        # Lookahead: não consome o nome do primeiro campo (Connected From, Connection State, etc.)
        # Negação de "Information" e "Info:" evita bater no bloco Definition.
        r"Connection\s+Information\s+Connection\s+(?=(?!Information|Info:)(?:Connected|Connection|Last|Device|Online|Inactive))",
    ),
    (
        "deviceInfo",
        # Formato novo: "Device Information Device Information App Version ..."
        # Formato antigo: "Device Info App Version ..."
        r"Device\s+Info(?:rmation)?(?:\s+Device\s+Info(?:rmation)?)?\s+App\s+Version",
    ),
    (
        "addressBook",
        # "Contacts Backup Setting" ou "Address Book Info Backup Setting"
        r"(?:Address\s+Book\s+Info|Contacts)\s+Backup\s+Setting",
    ),
    (
        "emails",
        # "Registered Email Addresses" é o marcador de dados (após "Emails Definition")
        r"Registered\s+Email\s+Addresses",
    ),
    (
        "ipAddresses",
        # Lookahead: não consome "Time" pois o parser usa esse label para capturar os registros.
        r"Ip\s+Addresses(?:\s+Definition)?\s+(?=Time\s+\d{4})",
    ),
    (
        "groupsInfo",
        # O texto real é "Groups Participating Groups" ou "Groups Owned Groups"
        # (o "Groups" inicial é a repetição do cabeçalho da seção após o Definition).
        # Lookahead: não consome "Participating Groups" / "Owned Groups" porque
        # o parser usa esses labels para localizar as subseções.
        r"Groups\s+(?=(?:Participating|Owned)\s+Groups)",
    ),
    (
        "smallBusiness",
        # Lookahead: não consome "Name" pois o parser usa "Small Medium Business Name" como âncora.
        r"Small\s+Medium\s+Business\s+(?=Name)",
    ),
    (
        "webInfo",
        # "Web Info Availability" ou outros campos de dados conhecidos
        # NÃO deve bater em "Web Info Groups" (menu de navegação)
        # NÃO deve bater em "Web Info:" (referência cruzada dentro de Definition)
        r"Web\s+Info\s+(?:Availability|Online\s+Since|Platform|Version|No\s+responsive\s+records)",
    ),
    (
        "identifiers",
        # "Identifiers No responsive records" ou "Identifiers Vanity ..."
        # O menu lateral também tem "Identifiers" mas seguido de "Print Options" ou "By Page",
        # não de "No responsive" ou "Vanity"/"Profile URI".
        r"Identifiers\s+(?=(?:No\s+responsive|Vanity|Profile\s+URI))",
    ),
    # --- Seção GDADOS (Group Participants) ---
    (
        "groupParticipants",
        # Dados reais: "Group Administrators N Total ..." ou "Group Participants N Total ..."
        # NÃO bate em "group Administrators:" (minúsculo + dois-pontos) do bloco Definition.
        r"(?=Group\s+(?:Administrators|Participants)\s+\d+\s+Total\s+)",
    ),
    # --- Seções PRTT (Message Log, Call Logs, Prospective Login IPs) ---
    (
        "messageLog",
        # Dados reais começam com "Message Log" seguido de um campo de registro
        # (Message Id, Group Id, Timestamp, Sender...).
        # NÃO bate em "Message Log Definition" nem no menu lateral.
        r"Message\s+Log\s+(?=(?:Message\s+(?:Id|Timestamp|Size|Style)|Group\s+Id|Sender|Timestamp)\b)",
    ),
    (
        "prospectiveLoginIPs",
        # "Prospective Login IPs Timestamp ..." ou "Prospective Login IPs IP Address ..."
        # Versões alternativas: "Ips" vs "IPs"
        r"Prospective\s+Login\s+IPs?\s+(?=(?:Timestamp|IP\s+Address)\b)",
    ),
    (
        "callLogs",
        # Dados reais começam com "Call Call Id" (cabeçalho repetido após Definition).
        # Lookahead: não consome "Call Id" pois o parser usa esse label.
        r"Call\s+(?=Call\s+Id\b)",
    ),
]

# Padrão completo para localizar qualquer âncora (usado para determinar cortes)
_ANCHOR_RE = re.compile(
    r"(?:" + r"|".join(pattern for _, pattern in SECTION_ANCHORS) + r")",
    re.DOTALL | re.IGNORECASE,
)


def _strip_definition_header(text: str, section_name: str) -> str:
    """
    Remove blocos "X Definition ..." de OUTRAS seções que ficam como resíduo
    no final de um bloco fatiado.

    Situação: o documento posiciona o bloco "Connection Information Definition"
    entre os dados de Small Medium Business e o anchor "Connection Information
    Connection Connected". O fatiador termina smallBusiness no anchor, mas o
    Definition text fica dentro do bloco.

    Estratégia: remove apenas sufixos que começam com um dos marcadores de
    seção conhecidos seguido de "Definition".
    """
    # Nomes de seção cujos blocos Definition podem aparecer como resíduo
    _section_names = [
        r"Connection\s+Info(?:rmation)?",
        r"Device\s+Info(?:rmation)?",
        r"Address\s+Book\s+Info",
        r"Contacts",
        r"Groups\s+Info",
        r"Small\s+Medium\s+Business",
        r"Web\s+Info",
        r"Emails",
        r"Identifiers",
        r"Ncmec\s+Reports",
        r"Message\s+Log",
        r"Call\s+Logs?",
        r"Prospective\s+Login\s+IPs?",
    ]
    _names_re = r"(?:" + r"|".join(_section_names) + r")"

    # Remove sufixo "X Definition ..." que aparece no final do bloco
    pattern_suffix = r"\s+" + _names_re + r"\s+Definition\s+.*$"
    cleaned = re.sub(pattern_suffix, "", text, flags=re.DOTALL | re.IGNORECASE)
    cleaned = cleaned.strip()

    # Remove prefixo quando o bloco começa direto com "X Definition ..."
    # (bloco de dados vazio; só sobrou o Definition da seção seguinte)
    pattern_prefix = r"^" + _names_re + r"\s+Definition\s+.*$"
    cleaned_prefix = re.sub(pattern_prefix, "", cleaned, flags=re.DOTALL | re.IGNORECASE).strip()

    if not cleaned_prefix and cleaned:
        # O bloco inteiro era um Definition de outra seção → sem dados reais
        return None

    return cleaned_prefix if cleaned_prefix else (cleaned if cleaned else None)


def _find_anchor_positions(text: str) -> list[tuple[str, int, int]]:
    """
    Retorna lista de (chave, pos_inicio_match, pos_fim_match) para cada âncora
    encontrada, na ordem de ocorrência no texto.
    """
    hits: list[tuple[str, int, int]] = []

    for key, pattern in SECTION_ANCHORS:
        m = re.search(pattern, text, re.DOTALL | re.IGNORECASE)
        if m:
            hits.append((key, m.start(), m.end()))

    # Ordena pela posição de início no texto
    hits.sort(key=lambda x: x[1])
    return hits


def slice_sections(html: str) -> dict[str, Optional[str]]:
    """
    Recebe o texto bsHtml (já extraído do HTML via BeautifulSoup ou similar).
    Retorna um dict com cada seção isolada, ou None se a seção não estiver
    presente no documento.

    Chaves possíveis:
        "connectionInfo", "deviceInfo", "addressBook", "emails",
        "ipAddresses", "groupsInfo", "smallBusiness", "webInfo"
    """
    # Pré-processa: remove barras invertidas e marcadores de quebra de página
    text = re.sub(r'\\', '', html).strip()
    text = re.sub(r'WhatsApp\s+Business\s+Record\s+Page\s*\d+', '', text, flags=re.IGNORECASE)
    text = re.sub(r'WhatsApp\s+Business\s+Record\b', '', text, flags=re.IGNORECASE)

    # Inicializa todas as chaves como None
    result: dict[str, Optional[str]] = {key: None for key, _ in SECTION_ANCHORS}

    # Localiza posições de início de cada âncora
    hits = _find_anchor_positions(text)

    if not hits:
        return result

    # Fatia: cada bloco vai do fim do match da âncora atual até o início do
    # match da próxima âncora (ou fim do texto)
    for i, (key, start, end) in enumerate(hits):
        next_start = hits[i + 1][1] if i + 1 < len(hits) else len(text)
        block = text[end:next_start].strip()
        result[key] = _strip_definition_header(block, key) if block else None

    return result


def debug_sections(html: str) -> None:
    """
    Imprime os primeiros 200 caracteres de cada seção encontrada.
    Útil para validação visual com HTMLs reais.
    """
    sections = slice_sections(html)
    print("=" * 60)
    print("SLICE DE SEÇÕES")
    print("=" * 60)
    for key, block in sections.items():
        if block is None:
            print(f"\n[{key}] → AUSENTE")
        else:
            preview = block[:200].replace('\n', '↵')
            print(f"\n[{key}] ({len(block)} chars)\n  {preview}")
    print("=" * 60)
