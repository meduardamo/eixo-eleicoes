"""Junta na planilha de transição o que o time de monitoramento levanta e as
notícias de transição da raspagem.

Fontes (só leitura):
- planilha "Secretarias e ministérios 2026 > 2027" do monitoramento: abas
  Secretários e Ministros (nome para 2027, exoneração, titular de outubro);
- planilha "Equipes de transição" do monitoramento: integrantes por estado;
- aba noticias da planilha da raspagem: linhas de tipo ou alerta "transição".

Destino: três abas da planilha de transição, reescritas inteiras a cada rodada
para que correção feita na origem chegue sozinha. As abas curadas à mão
(Decretos de transição etc.) não são tocadas.

    python -m outros.transicao_sincroniza [--seco]

IDs só por variável de ambiente (repo público): SPREADSHEET_ID_TRANSICAO,
SPREADSHEET_ID_MON_SECRETARIOS, SPREADSHEET_ID_MON_EQUIPES e
SPREADSHEET_ID_TSE (a da raspagem de notícias).
"""
import json
import os
import re
import sys
import unicodedata
from datetime import datetime

import gspread
from google.oauth2.service_account import Credentials

SECO = "--seco" in sys.argv

ABA_NOMES = "Nomes da transição"
ABA_SECRETARIADO = "Secretariado 2027"
ABA_NOTICIAS = "Notícias de transição"

UF_POR_NOME = {
    "acre": "AC", "alagoas": "AL", "amapa": "AP", "amazonas": "AM", "bahia": "BA",
    "ceara": "CE", "distrito federal": "DF", "espirito santo": "ES", "goias": "GO",
    "maranhao": "MA", "mato grosso": "MT", "mato grosso do sul": "MS",
    "minas gerais": "MG", "para": "PA", "paraiba": "PB", "parana": "PR",
    "pernambuco": "PE", "piaui": "PI", "rio de janeiro": "RJ",
    "rio grande do norte": "RN", "rio grande do sul": "RS", "rondonia": "RO",
    "roraima": "RR", "santa catarina": "SC", "sao paulo": "SP", "sergipe": "SE",
    "tocantins": "TO",
}

# Espelha _RE_TITULO_FEDERAL de noticias_eleicoes_scraper.py: transição com
# ministério no título é do governo federal, mesmo que o modelo tenha dado a UF
# de quem é cotado.
_TERMOS_LULA_FEDERAL = (
    r"(?:(?:formacao|montagem|composicao)\s+d[eo]\s+(?:novo\s+|proximo\s+)?governo"
    r"|proximo governo|novo governo|quarto governo|lotear|stf|centrao|casa civil"
    r"|ajuste fiscal|pacote fiscal|posse presidencial|posse de lula|sobreaviso"
    r"|equipe economica|haddad|durigan|moretti|dino|alckmin|janja)"
)
RE_TITULO_FEDERAL = re.compile(
    r"(?<!ex-)\bministr[oa]s?\b|\bministerios?\b(?!\s+publico)|\besplanada\b"
    r"|reforma ministerial|\blula\s+(?:3|4|iii|iv)\b|\b(?:4o|quarto)\s+mandato\s+de\s+lula\b"
    r"|\balcolumbre\b|^governo lula\b|\b(?:mcti|mdic|mds|midr|mjsp)\b"
    r"|\b(?:ibovespa|juros futuros|ativos brasileiros|incerteza fiscal|agenda fiscal"
    r"|taxa de juros|selic|banco central|alta do dolar|dolar\b.*(?:real|r\$|queda|sobe|fecha|bate|alta)"
    r"|pec da seguranca|nova pasta da seguranca publica|desenvolvimento regional"
    r"|sucessao de mucio|mucio na defesa|tarciana medeiros|presidencia do bb"
    r"|comando da pf|chefe da pf|andrei na pf|lara resende|plano moretti"
    r"|equipe ministerial|gakiya)\b|\bcamilo\b.*\bcasa civil\b|^r70:.*flavio bolsonaro\b"
    r"|(?<!cadu de )\blula\b.*?\b" + _TERMOS_LULA_FEDERAL + r"\b"
    r"|\b" + _TERMOS_LULA_FEDERAL + r"\b.*?(?<!cadu de )\blula\b"
    r"|(?<!secretaria da )(?<!secretario da )(?<!secretaria de )(?<!secretario de )(?<!de estado da )"
    r"\bfazenda\b(?!\s+(?:estadual\b|(?:do|de|da)\s+(?:estado|estadual|rio|sao paulo|minas|bahia|parana|goias|pernambuco|ceara|para|piaui|maranhao|alagoas|sergipe|paraiba|amazonas|acre|amapa|roraima|rondonia|tocantins|mato grosso|espirito santo|santa catarina|distrito federal|df|rs|sp|rj|mg|ba|pe|ce|go|pr|sc|es|ma|pa|pi|al|se|pb|am|ac|ap|rr|ro|to|mt|ms|rn)\b))")
RE_FEDERAL_MIN = re.compile(
    r"\b(?:ministerio da fazenda|ministro da fazenda|fora da esplanada|no lula 4"
    r"|equipe economica do proximo governo|nunca tratei com lula|tratado sobre cargos"
    r"|convite de lula|aceitara ministerio|ida de .* a ministerio|assumir ministerio"
    r"|assumir o ministerio|cotado para ser ministro de lula|cotado para a fazenda"
    r"|ministerio no governo lula|ministerio do governo lula|trajetoria de rafael fonteles)\b"
)
RE_TITULO_FEDERAL_FRACO = re.compile(r"\bquarto mandato\b|governo lula")
RE_CONTEXTO_ESTADUAL = re.compile(
    r"\b(?:no|do|da|em|para o|pelo|na|dos|das)\s+(?:rn|rs|mg|sp|rj|pr|pe|ba|ce|pa|ma|to|ro|rr|ap|am|ac|al|se|pb|pi|go|mt|ms|df|es|sc|minas|rio|parana|pernambuco|bahia|ceara|paraiba|alagoas|sergipe|goias|maranhao|amazonas|amapa|rondonia|roraima|tocantins|santa catarina|sao paulo|espirito santo|natal|recife|salvador|fortaleza|curitiba|porto alegre|belo horizonte)\b"
)

_RE_UF_MANCHETE = {
    uf: re.compile(pat) for uf, pat in {
        "AC": r"\b(?:acre|acrean[oa]s?)\b",
        "AL": r"\b(?:alagoas|alagoan[oa]s?)\b",
        "AP": r"\b(?:amapa|amapaenses?)\b",
        "AM": r"\b(?:amazonas|amazonenses?)\b",
        "BA": r"\b(?:bahia|baian[oa]s?)\b",
        "CE": r"\b(?:ceara|cearenses?)\b",
        "DF": r"\b(?:distrito federal|brasilienses?)\b",
        "ES": r"\b(?:espirito santo|capixabas?)\b",
        "GO": r"\b(?:goias|goian[oa]s?)\b",
        "MA": r"\b(?:maranhao|maranhenses?)\b",
        "MT": r"\bmato grosso\b",
        "MS": r"\b(?:mato grosso do sul|sul-mato-grossenses?)\b",
        "MG": r"\b(?:minas gerais|minas|mineir[oa]s?)\b",
        "PA": r"\b(?:no|do|em)\s+para\b|\bparaenses?\b",
        "PB": r"\b(?:paraiba|paraiban[oa]s?)\b",
        "PR": r"\b(?:parana|paranaenses?)\b",
        "PE": r"\b(?:pernambuco|pernambucan[oa]s?)\b",
        "PI": r"\b(?:piaui|piauienses?)\b",
        "RJ": r"\b(?:rio de janeiro|rio|fluminenses?|cariocas?)\b",
        "RN": r"\b(?:rio grande do norte|potiguares?)\b",
        "RS": r"\b(?:rio grande do sul|gauchos?|gauchas?)\b",
        "RO": r"\b(?:rondonia|rondonienses?)\b",
        "RR": r"\b(?:roraima|roraimenses?)\b",
        "SC": r"\b(?:santa catarina|catarinenses?)\b",
        "SP": r"\b(?:sao paulo|paulistas?|paulistan[oa]s?)\b",
        "SE": r"\b(?:sergipe|sergipan[oa]s?)\b",
        "TO": r"\b(?:tocantins|tocantinenses?)\b",
    }.items()
}
_RE_SIGLA_EXATA = re.compile(
    r"\b(AC|AL|AP|AM|BA|CE|DF|ES|GO|MA|MT|MS|MG|PA|PB|PR|PE|PI|RJ|RN|RS|RO|RR|SC|SP|SE|TO)\b"
)

_RE_GOV_UF = [
    (re.compile(pat), uf) for pat, uf in {
        r"\b(?:luciano )?zucco\b": "RS", r"\b(?:sergio )?moro\b": "PR", r"\btarcisio\b": "SP",
        r"\bcleitinho\b": "MG", r"\bdouglas ruas\b": "RJ", r"\braquel lyra\b": "PE",
        r"\bjeronimo(?: rodrigues)?\b": "BA", r"\beduardo braide\b": "MA", r"\bcadu(?: xavier)?\b": "RN",
        r"\bpazolini\b": "ES", r"\bomar aziz\b": "AM", r"\b(?:dr\.? )?furlan\b": "AP",
        r"\bjhc\b": "AL", r"\bvicentinho(?: junior)?\b": "TO", r"\blucas ribeiro\b": "PB", r"\blucas para os novos secretarios\b": "PB",
        r"\brafael fonteles\b": "PI", r"\belmano\b": "CE", r"\bjorginho(?: mello)?\b": "SC",
        r"\bdaniel vilela\b": "GO", r"\botaviano pivetta\b": "MT", r"\beduardo riedel\b": "MS",
        r"\bfabio mitidieri\b": "SE", r"\bmailza\b": "AC", r"\bcelina leao\b": "DF",
        r"\bsergio goncalves\b": "RO", r"\bdenarium\b": "RR",
    }.items()
]

_PESSOAS_FEDERAIS = {
    "lula", "luiz inacio lula da silva", "presidente lula",
    "fernando haddad", "haddad", "luiz marinho", "jose mucio",
    "moses rodrigues", "flavio bolsonaro",
}


def sem_acento(texto) -> str:
    return unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode().lower().strip()


def limpo(texto) -> str:
    return " ".join(str(texto or "").replace("\xa0", " ").split())


def _gc():
    creds_json = os.getenv("GOOGLE_CREDENTIALS_JSON", "")
    info = json.loads(creds_json) if creds_json else json.load(open("credentials.json", encoding="utf-8"))
    # BackOffHTTPClient repete a chamada quando o Sheets devolve 429 (cota de
    # leitura por minuto, dividida com os outros robôs da mesma credencial).
    return gspread.authorize(Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/spreadsheets"]),
        http_client=gspread.http_client.BackOffHTTPClient)


def _id(nome: str) -> str:
    valor = os.getenv(nome, "").strip()
    if not valor:
        sys.exit(f"falta a variável {nome}")
    return valor


def ler_com_links(planilha, aba: str, quebras: bool = False) -> list:
    """Linhas da aba como [(texto, link)], com o link da célula quando houver
    (HYPERLINK, link inserido ou link num trecho do texto). quebras=True
    mantém a quebra de linha dentro da célula (um nome por linha)."""
    arruma = (lambda t: "\n".join(filter(None, map(limpo, str(t or "").split("\n"))))) if quebras else limpo
    meta = planilha.fetch_sheet_metadata(params={
        "includeGridData": "true", "ranges": f"'{aba}'",
        "fields": "sheets.data.rowData.values(formattedValue,hyperlink,"
                  "textFormatRuns.format.link.uri)"})
    linhas = []
    for linha in meta["sheets"][0]["data"][0].get("rowData", []):
        celulas = []
        for v in linha.get("values", []):
            link = v.get("hyperlink", "")
            if not link:
                link = next((r["format"]["link"]["uri"] for r in v.get("textFormatRuns", [])
                             if r.get("format", {}).get("link", {}).get("uri")), "")
            celulas.append((arruma(v.get("formattedValue", "")), link))
        linhas.append(celulas)
    return linhas


def _cabecalho(linhas: list) -> int:
    """Índice da primeira linha com 3 células preenchidas (a aba de equipes
    tem um título solto na linha 1)."""
    for i, l in enumerate(linhas):
        if sum(1 for t, _ in l if t) >= 3:
            return i
    return 0


def _por_nome(linhas: list):
    """Gera dicts {coluna normalizada: (texto, link)} a partir do cabeçalho."""
    i = _cabecalho(linhas)
    nomes = [sem_acento(limpo(t)) for t, _ in linhas[i]]
    for l in linhas[i + 1:]:
        l = l + [("", "")] * (len(nomes) - len(l))
        if any(t for t, _ in l):
            yield {n: l[j] for j, n in enumerate(nomes) if n}


def _uma_linha(d: dict) -> dict:
    """Mesmo dict, com quebras de linha viradas espaço (campos de um valor só)."""
    return {n: (limpo(t), lk) for n, (t, lk) in d.items()}


def _campo(d: dict, *inicios) -> tuple:
    """(texto, link) da primeira coluna cujo nome começa por um dos inícios."""
    for inicio in inicios:
        for nome, valor in d.items():
            if nome.startswith(sem_acento(inicio)):
                return valor
    return ("", "")


def _exato(d: dict, nome: str) -> tuple:
    """(texto, link) da coluna com esse nome exato ("Fonte" não é "Fonte Oficial")."""
    return d.get(sem_acento(nome), ("", ""))


def _link(texto: str, link: str) -> str:
    return link or (texto if texto.startswith("http") else "")


def _situacao_do_nome(texto: str, padrao: str = "Anunciado") -> tuple:
    """'Maria Gabriela Bessa - cotada' -> ('Maria Gabriela Bessa', 'Cotado')."""
    m = re.search(r"\s*[-–(]\s*(cotad|anunciad|nomead|confirmad)[oa]s?\)?\s*$", texto, re.I)
    if not m:
        return texto, padrao
    rotulo = {"cotad": "Cotado", "nomead": "Nomeado"}.get(sem_acento(m[1]), "Anunciado")
    return texto[:m.start()].strip(), rotulo


# Coluna Status das abas do monitoramento (desde 03/11/2026).
STATUS = {"cotado": "Cotado", "definido": "Anunciado", "anunciado": "Anunciado",
          "nomeado": "Nomeado"}


def _nomes_da_celula(texto: str) -> list:
    """Uma célula pode trazer vários nomes, um por linha ("- Fulano (PT-CE);")."""
    saida = []
    for parte in re.split(r"\n+", str(texto or "")):
        parte = re.sub(r"^[\s\-–•]+|[\s;,.]+$", "", parte)
        if parte:
            saida.append(parte)
    return saida


def _data_do_anuncio(texto: str) -> str:
    """'3/11' -> '03/11/2026'; data completa fica como está."""
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})(?:/(\d{2,4}))?", texto.strip())
    if not m:
        return texto.strip()
    ano = m[3] or "2026"
    ano = "20" + ano if len(ano) == 2 else ano
    return f"{int(m[1]):02d}/{int(m[2]):02d}/{ano}"


# ─── Monitoramento ───────────────────────────────────────────────────────────

def _equipes_com_colunas_soltas(planilha) -> list:
    """A aba de equipes tem duas colunas sem cabeçalho (tipo e situação).
    Dá nome a elas antes de ler por nome."""
    linhas = ler_com_links(planilha, "Equipes de Transição")
    i = _cabecalho(linhas)
    largura = max(len(l) for l in linhas)
    cab = list(linhas[i]) + [("", "")] * (largura - len(linhas[i]))
    vazias = [j for j, (t, _) in enumerate(cab) if not t and j > 0]
    for j, nome in zip(vazias, ("__tipo", "__situacao")):
        cab[j] = (nome, "")
    linhas[i] = cab
    return linhas


def nomes_da_transicao(planilha) -> list:
    """Integrantes das equipes de transição, governo atual e eleito."""
    linhas = _equipes_com_colunas_soltas(planilha)
    i = _cabecalho(linhas)
    nomes = [t if t.startswith("__") else sem_acento(t) for t, _ in linhas[i]]
    saida = []
    for l in linhas[i + 1:]:
        l = l + [("", "")] * (len(nomes) - len(l))
        d = {n: l[j] for j, n in enumerate(nomes) if n}
        estado = _campo(d, "estado")[0]
        uf = UF_POR_NOME.get(sem_acento(estado), estado.upper() if len(estado) == 2 else "")
        nome = _campo(d, "nome do integrante")[0]
        if not uf or not nome:
            continue
        ato, link = _campo(d, "ato de nomeacao", "noticia ou ato")
        saida.append([uf, _campo(d, "governador eleito")[0], nome,
                      _campo(d, "tematica")[0], _campo(d, "representa")[0],
                      # tipo em branco: a aba é de integrantes de transição (Leia-me)
                      d.get("__tipo", ("", ""))[0] or "Transição", d.get("__situacao", ("", ""))[0],
                      ato, _link(ato, link)])
    return saida


def _fonte_do_nome(d: dict) -> tuple:
    """(data do anúncio, link da fonte) da linha. 'Fonte Oficial' é a página do
    titular de hoje e não serve de origem do nome para 2027."""
    texto, link = _exato(d, "fonte")
    return _data_do_anuncio(_campo(d, "data de anuncio")[0]), _link(texto, link)


def secretariado(planilha) -> list:
    """Uma linha por nome para 2027, e as linhas com mudança no titular de hoje
    (ato de exoneração ou titular de outubro). O '*' da coluna de exoneração
    marca pasta prioritária, não ato, e não conta.

    Situação: coluna Status (Cotado / Definido); sem Status, vale o sufixo
    antigo "- cotado" no nome; ato de nomeação preenchido = Nomeado."""
    saida = []
    for bruto in _por_nome(ler_com_links(planilha, "Secretários", quebras=True)):
        d = _uma_linha(bruto)
        uf = _campo(d, "uf")[0]
        novos = _nomes_da_celula(_campo(bruto, "cotado 2027", "ocupante do cargo 2027")[0])
        exon = _campo(d, "decreto/ato de exoneracao")[0].strip("* ").strip()
        outubro = _campo(d, "ocupante do cargo out")[0]
        if not (novos or exon or outubro):
            continue
        status = STATUS.get(sem_acento(_exato(d, "status")[0]), "")
        nomeacao, link_nom = _campo(d, "decreto/ato de nomeacao")
        data, fonte = _fonte_do_nome(d)
        base = [uf, _campo(d, "secretaria de estado")[0], _campo(d, "cargo oficial")[0],
                _campo(d, "ocupante do cargo set")[0], outubro, exon]
        for novo in novos or [""]:
            nome, situacao = _situacao_do_nome(novo) if novo else ("", "")
            if nome and status:
                situacao = status
            if nome and nomeacao:
                situacao = "Nomeado"
            saida.append(base + [nome, situacao, data if nome else "", nomeacao,
                                 _link(nomeacao, link_nom) or (fonte if nome else ""),
                                 _campo(d, "pasta em 2027")[0] if nome else ""])
    for bruto in _por_nome(ler_com_links(planilha, "Ministros", quebras=True)):
        d = _uma_linha(bruto)
        novos = _nomes_da_celula(_campo(bruto, "cotado 2027", "ocupante do cargo 2027")[0])
        ato, link = _campo(d, "decreto/ato")
        if not (novos or ato):
            continue
        data, fonte = _fonte_do_nome(d)
        base = ["BR", _campo(d, "orgao federal")[0], _campo(d, "cargo oficial")[0],
                _campo(d, "ocupante do cargo")[0], "", ato if not novos else ""]
        status = STATUS.get(sem_acento(_exato(d, "status")[0]), "")
        for novo in novos or [""]:
            # a coluna é de cotados; sem Status nem sufixo, o nome é cotado
            nome, situacao = _situacao_do_nome(novo, "Cotado") if novo else ("", "")
            if nome and status:
                situacao = status
            saida.append(base + [nome, situacao, data if nome else "", ato if novos else "",
                                 _link(ato, link) or (fonte if nome else ""), ""])
    return saida


# ─── Notícias ────────────────────────────────────────────────────────────────

def _uf_da_busca(busca: str) -> str:
    """Busca de transição por estado: '<estado> ("equipe de transição" OR ...)'."""
    if '("equipe de transição"' not in busca:
        return ""
    return UF_POR_NOME.get(sem_acento(busca.split(' ("equipe de transição"')[0]), "")


def _resolver_uf_noticia(uf: str, manchete_raw: str, manchete_norm: str, candidato: str, busca: str) -> str:
    """Corrige UF de notícia de transição que vazou por veículo regional:
    puxa matéria federal/mercado para BR e matéria exclusiva de governador de
    outro estado para a UF correta."""
    if not uf:
        if RE_TITULO_FEDERAL.search(manchete_norm) or RE_TITULO_FEDERAL_FRACO.search(manchete_norm):
            return "BR"
        uf = _uf_da_busca(busca) or "BR"
    if uf == "BR":
        return "BR"
    siglas = set(_RE_SIGLA_EXATA.findall(manchete_raw or ""))
    has_local_uf = (uf in siglas) or bool(_RE_UF_MANCHETE.get(uf) and _RE_UF_MANCHETE[uf].search(manchete_norm))
    has_local_gov = any(rx.search(manchete_norm) for rx, guf in _RE_GOV_UF if guf == uf)
    if RE_FEDERAL_MIN.search(manchete_norm) and not RE_CONTEXTO_ESTADUAL.search(manchete_norm):
        return "BR"
    if RE_TITULO_FEDERAL.search(manchete_norm) and not RE_CONTEXTO_ESTADUAL.search(manchete_norm) and not has_local_gov:
        return "BR"
    if sem_acento(candidato) in _PESSOAS_FEDERAIS and not has_local_uf and not has_local_gov:
        if not any(rx.search(manchete_norm) for rx, _ in _RE_GOV_UF):
            return "BR"
    if not has_local_uf and not has_local_gov:
        outras = {guf for rx, guf in _RE_GOV_UF if rx.search(manchete_norm)}
        if len(outras) == 1:
            return next(iter(outras))
    return uf


def _chave_manchete(manchete: str) -> str:
    return re.sub(r"\W+", "", sem_acento(manchete))[:90]


def _data(texto: str):
    # A planilha também traz o dia sem zero e com hora ("9/11/2026 0:00").
    m = re.match(r"\s*(\d{1,2})/(\d{1,2})/(\d{4})", texto or "")
    try:
        return datetime(int(m[3]), int(m[2]), int(m[1])) if m else None
    except ValueError:
        return None


def noticias(planilha) -> tuple:
    """Notícias de transição e as manchetes de todas as linhas da aba da
    raspagem, de transição ou não."""
    aba = planilha.worksheet("noticias")
    cab = aba.row_values(1)
    quero = ["titulo", "fonte", "data", "link", "link_real", "uf", "tipo",
             "alerta_tema", "candidato", "busca"]
    idx = {c: cab.index(c) for c in quero if c in cab}
    letras = {c: gspread.utils.rowcol_to_a1(1, i + 1).rstrip("1") for c, i in idx.items()}
    blocos = aba.batch_get([f"{letras[c]}2:{letras[c]}" for c in idx])
    colunas = dict(zip(idx, blocos))
    total = max((len(b) for b in blocos), default=0)

    def v(c, i):
        b = colunas.get(c) or []
        return limpo(b[i][0]) if i < len(b) and b[i] else ""

    vistas, saida, todas = set(), [], set()
    for i in range(total):
        bruto = v("titulo", i)
        todas.add(_chave_manchete(bruto.rpartition(" - ")[0] or bruto))
        if "transição" not in (v("tipo", i), v("alerta_tema", i)):
            continue
        titulo = v("titulo", i)
        manchete, _, veiculo = titulo.rpartition(" - ")
        manchete, veiculo = (manchete, veiculo) if manchete else (titulo, v("fonte", i))
        chave = _chave_manchete(manchete)
        if not chave or chave in vistas:
            continue
        vistas.add(chave)
        candidato = v("candidato", i)
        uf = _resolver_uf_noticia(v("uf", i).upper(), manchete, sem_acento(manchete), candidato, v("busca", i))
        dia = _data(v("data", i))
        saida.append([dia.strftime("%d/%m/%Y") if dia else v("data", i)[:10], uf, "Gov. Federal" if uf == "BR" else "Subnacional",
                      candidato, manchete, veiculo, v("link_real", i) or v("link", i)])

    return _por_data(saida), todas


def _por_data(linhas: list) -> list:
    return sorted(linhas, key=lambda l: _data(l[0]) or datetime.min, reverse=True)


def juntar_com_gravadas(novas: list, gravadas: list, na_raspagem: set) -> list:
    """Mantém as notícias já gravadas na planilha de transição que a raspagem
    não guarda mais.

    A aba da raspagem é limpa de tempos em tempos para não travar por tamanho, e
    a limpeza não pode apagar o que já está na planilha de transição. Só sai a
    notícia que ainda está na raspagem e deixou de ser de transição lá
    (reclassificada).
    """
    vistas = {_chave_manchete(l[4]) for l in novas}
    saida = list(novas)
    for l in gravadas:
        l = (l + [""] * 7)[:7]
        chave = _chave_manchete(l[4])
        if not chave or chave in vistas or chave in na_raspagem:
            continue
        vistas.add(chave)
        d = _data(l[0])
        if d:
            l[0] = d.strftime("%d/%m/%Y")
        saida.append(l)
    return _por_data(saida)


def noticias_gravadas(planilha) -> list:
    try:
        return planilha.worksheet(ABA_NOTICIAS).get_all_values()[1:]
    except gspread.WorksheetNotFound:
        return []


# ─── Gravação ────────────────────────────────────────────────────────────────

MARINHO = {"red": 25 / 255, "green": 45 / 255, "blue": 78 / 255}
GELO = {"red": 244 / 255, "green": 243 / 255, "blue": 239 / 255}
BRANCO = {"red": 1, "green": 1, "blue": 1}


def gravar(planilha, titulo: str, cabecalho: list, linhas: list, larguras: list):
    """Reescreve a aba inteira no padrão Eixo (Montserrat 10, cabeçalho
    marinho, corpo gelo, alinhamento no meio) e corta a grade no tamanho."""
    try:
        aba = planilha.worksheet(titulo)
    except gspread.WorksheetNotFound:
        aba = planilha.add_worksheet(titulo, rows=len(linhas) + 1, cols=len(cabecalho))
    n_linhas, n_cols = len(linhas) + 1, len(cabecalho)
    aba.resize(rows=max(n_linhas, 2), cols=n_cols)
    aba.update([cabecalho] + linhas, "A1", value_input_option="RAW")
    if n_linhas == 1:
        aba.batch_clear(["A2:Z2"])
    sid = aba.id
    tudo = {"sheetId": sid, "startRowIndex": 0, "endRowIndex": max(n_linhas, 2),
            "startColumnIndex": 0, "endColumnIndex": n_cols}
    pedidos = [
        {"repeatCell": {"range": tudo, "cell": {"userEnteredFormat": {
            "backgroundColor": GELO, "verticalAlignment": "MIDDLE", "wrapStrategy": "WRAP",
            "textFormat": {"fontFamily": "Montserrat", "fontSize": 10}}},
            "fields": "userEnteredFormat(backgroundColor,verticalAlignment,wrapStrategy,textFormat)"}},
        {"repeatCell": {"range": dict(tudo, endRowIndex=1), "cell": {"userEnteredFormat": {
            "backgroundColor": MARINHO, "verticalAlignment": "MIDDLE",
            "textFormat": {"fontFamily": "Montserrat", "fontSize": 10, "bold": True,
                           "foregroundColor": BRANCO}}},
            "fields": "userEnteredFormat(backgroundColor,verticalAlignment,textFormat)"}},
        {"updateSheetProperties": {"properties": {"sheetId": sid, "gridProperties": {"frozenRowCount": 1}},
                                   "fields": "gridProperties.frozenRowCount"}},
    ]
    for j, px in enumerate(larguras):
        pedidos.append({"updateDimensionProperties": {
            "range": {"sheetId": sid, "dimension": "COLUMNS", "startIndex": j, "endIndex": j + 1},
            "properties": {"pixelSize": px}, "fields": "pixelSize"}})
    planilha.batch_update({"requests": pedidos})


def main():
    gc = _gc()
    nomes = nomes_da_transicao(gc.open_by_key(_id("SPREADSHEET_ID_MON_EQUIPES")))
    secret = secretariado(gc.open_by_key(_id("SPREADSHEET_ID_MON_SECRETARIOS")))
    notas, na_raspagem = noticias(gc.open_by_key(_id("SPREADSHEET_ID_TSE")))
    destino = gc.open_by_key(_id("SPREADSHEET_ID_TRANSICAO"))
    da_raspagem = len(notas)
    notas = juntar_com_gravadas(notas, noticias_gravadas(destino), na_raspagem)
    print(f"notícias da raspagem: {da_raspagem}; mantidas da planilha: {len(notas) - da_raspagem}")
    print(f"nomes da transição: {len(nomes)}; secretariado: {len(secret)}; notícias: {len(notas)}")
    if SECO:
        for l in nomes[:3] + secret[:3] + notas[:3]:
            print("  ", l)
        return
    gravar(destino, ABA_NOMES,
           ["UF", "Governador eleito", "Nome", "Temática", "Governo", "Tipo", "Situação",
            "Ato ou fonte", "Link"], nomes, [50, 150, 210, 200, 120, 150, 120, 320, 220])
    gravar(destino, ABA_SECRETARIADO,
           ["UF", "Órgão", "Cargo", "Titular (set/2026)", "Titular (out/2026)", "Exoneração",
            "Nome para 2027", "Situação", "Data do anúncio", "Ato de nomeação", "Link",
            "Pasta em 2027"],
           secret, [50, 260, 240, 200, 180, 220, 200, 100, 110, 220, 220, 260])
    gravar(destino, ABA_NOTICIAS,
           ["Data", "UF", "Escopo", "Pessoa", "Manchete", "Veículo", "Link"],
           notas, [90, 50, 110, 160, 480, 160, 260])
    print("gravado")


if __name__ == "__main__":
    main()
