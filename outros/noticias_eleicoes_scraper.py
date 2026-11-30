"""
Alertas de notícias sobre candidaturas.

Usado na fase das convenções (julho), quando o TSE ainda não tem dado. A gente
monitora notícia por palavra-chave e usa pra montar a matriz de quem foi anunciado.
Fonte: Google Notícias (RSS). A classificação fica por conta do Gemini (ver TODO).

Além de classificar, a rodada decide o que é alerta (régua em ALERTA_TEMAS),
escreve o texto pronto pro WhatsApp na coluna 'resumo' e manda um email com os
alertas novos ao fim da raspagem. A régua veio do prompt do agente de
monitoramento que o time usa no Slack, então a classificação daqui e o alerta
que a Monique cria por lá seguem o mesmo critério.

Em 01/09/2026 a Jessica e o Fe fecharam a pauta do que a busca diária tem que
cobrir: debate e sabatina, visita de presidenciável no estado, pesquisa
divulgada, fato com potencial impacto eleitoral e impugnação de candidatura. Os
cinco viraram tema de alerta (ALERTA_TEMAS) e têm termo de busca próprio
(TERMOS_FATO, TERMOS_VISITA, PAUTAS_UF).

Em 08/10/2026, com o 1º turno encerrado, entrou a transição de governo nos
estados no que toca às pastas de Educação e Saúde (pedido da Eduarda): quem
entra, quem sai e quem cuida da área na equipe de transição. Tem termo de busca
próprio (TERMOS_TRANSICAO) e tema de alerta ("transição"). Em 15/10/2026 a lista
de pastas passou de duas para doze (PASTAS_TRANSICAO). No mesmo dia o tipo "transição"
passou a valer para todas as secretarias estaduais (fica na planilha e no
painel), e o alerta por email continua só nas doze. Em 27/10/2026, com Lula
reeleito, entrou o governo federal (BUSCAS_TRANSICAO_FEDERAL): ministro que sai,
fica ou é cotado, reforma ministerial e, na terceira busca, secretário-executivo,
secretário nacional, FNDE e Inep. O tipo vale para todo ministério; o
alerta vale para os ministérios das doze pastas somados à lista do monitor do
DOU (MINISTERIOS_TRANSICAO e UNIDADES_TRANSICAO_FEDERAL) e ao desenho
ministerial.

Secrets do email: BREVO_API_KEY, EMAIL, DESTINATARIOS_NOTICIAS (ou DESTINATARIOS).
Sem eles a rodada segue normal, só não envia.
"""

import json
import os
import re
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import requests
from googlenewsdecoder import gnewsdecoder
from newspaper import Article
from compartilhado.email_utils import EIXO_MARINHO, destinatarios, enviar_email
from compartilhado.relatorios_sheets_utils import (
    _col_count_atual, _sem_acento, autorizar_com_retry as _autorizar)

HEADERS = {"User-Agent": "Mozilla/5.0"}

GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.6-flash")

# Classificar manchete é tarefa de extração, não de raciocínio: numa rodada real
# (335 notícias) o modelo gastou 473 mil tokens de pensamento para 21 mil de
# saída, ou seja, quase todo o custo e boa parte do tempo de resposta foram
# pensamento. Com orçamento 0 o flash responde direto. Suba pra 512/1024 pelo
# env se a qualidade da classificação cair; -1 devolve o pensamento dinâmico
# (comportamento antigo).
GEMINI_THINKING_BUDGET = int(os.getenv("GEMINI_THINKING_BUDGET", "0"))

# Coleta e classificação são espera de rede, não CPU: rodando uma de cada vez o
# scraper levava 66 min (9 de coleta + 56 classificando ~10s por notícia).
# Medido com os links reais da planilha: 8 threads baixam artigo em 0,54s em vez
# de 3,7s, e 6 buscas em paralelo no RSS do Google não tomam bloqueio.
WORKERS_RSS = int(os.getenv("NOTICIAS_WORKERS_RSS", "6"))
WORKERS_CLASSIFICACAO = int(os.getenv("NOTICIAS_WORKERS", "8"))

# Uso acumulado de tokens do Gemini nesta execução (processo novo a cada rodada
# do workflow, então não precisa resetar entre chamadas).
USO_TOKENS = {"chamadas": 0, "entrada": 0, "saida": 0, "pensamento": 0}
_LOCK_USO = threading.Lock()


def _registrar_uso(resp):
    meta = getattr(resp, "usage_metadata", None)
    if not meta:
        return
    with _LOCK_USO:   # a classificação roda em várias threads
        USO_TOKENS["chamadas"] += 1
        USO_TOKENS["entrada"] += getattr(meta, "prompt_token_count", 0) or 0
        USO_TOKENS["saida"] += getattr(meta, "candidates_token_count", 0) or 0
        USO_TOKENS["pensamento"] += getattr(meta, "thoughts_token_count", 0) or 0


def _custo_estimado(entrada, saida, pensamento):
    # preço aproximado da faixa "flash" (~$0,30/1M tokens de entrada, ~$2,50/1M de
    # saída, saída e pensamento cobram na mesma tabela). Ajuste se trocar de modelo
    # (GEMINI_MODEL) ou se o preço mudar. Estimativa, não fatura oficial; confira o
    # console de billing do Google pro valor exato.
    return (entrada / 1_000_000 * 0.30) + ((saida + pensamento) / 1_000_000 * 2.50)


def _resumo_uso_tokens(rotulo, uso):
    if not uso["chamadas"]:
        return
    custo = _custo_estimado(uso["entrada"], uso["saida"], uso["pensamento"])
    print(f"\nGemini ({rotulo}): {uso['chamadas']} chamada(s) · "
          f"{uso['entrada']:,} tokens entrada · {uso['saida']:,} saída · "
          f"{uso['pensamento']:,} pensamento · custo estimado ${custo:.4f}")


SHEET_ID  = os.getenv("SPREADSHEET_ID_TSE", "1Vo-2oa11JpPaYC051Z0UYNR1yJZdhYW4RJeylHfX-bA")
SHEET_ABA = "noticias"

# Planilha com os sites/blogs regionais (colunas Link, Estado).
SITES_ID  = os.getenv("SPREADSHEET_ID_SITES", "")
SITES_ABA = os.getenv("SITES_ABA", "deduplicado")

NOME_UF = {
    'acre': 'AC', 'alagoas': 'AL', 'amapá': 'AP', 'amapa': 'AP', 'amazonas': 'AM',
    'bahia': 'BA', 'ceará': 'CE', 'ceara': 'CE', 'distrito federal': 'DF',
    'espírito santo': 'ES', 'espirito santo': 'ES', 'goiás': 'GO', 'goias': 'GO',
    'maranhão': 'MA', 'maranhao': 'MA', 'mato grosso': 'MT',
    'mato grosso do sul': 'MS', 'minas gerais': 'MG', 'pará': 'PA', 'para': 'PA',
    'paraíba': 'PB', 'paraiba': 'PB', 'paraná': 'PR', 'parana': 'PR',
    'pernambuco': 'PE', 'piauí': 'PI', 'piaui': 'PI', 'rio de janeiro': 'RJ',
    'rio grande do norte': 'RN', 'rio grande do sul': 'RS', 'rondônia': 'RO',
    'rondonia': 'RO', 'roraima': 'RR', 'santa catarina': 'SC', 'são paulo': 'SP',
    'sao paulo': 'SP', 'sergipe': 'SE', 'tocantins': 'TO',
}

_SA_FIELDS = {
    "type", "project_id", "private_key_id", "private_key", "client_email",
    "client_id", "auth_uri", "token_uri", "auth_provider_x509_cert_url",
    "client_x509_cert_url", "universe_domain",
}


_CLIENT = None
_LOCK_CLIENT = threading.Lock()

def _gemini_client():
    global _CLIENT
    if _CLIENT is not None:
        return _CLIENT
    with _LOCK_CLIENT:   # várias threads pedem o cliente na primeira classificação
        if _CLIENT is not None:
            return _CLIENT
        return _criar_gemini_client()


def _criar_gemini_client():
    global _CLIENT
    from google import genai
    key = os.getenv("GEMINI_API_KEY", "")
    if not key:
        try:
            import streamlit as st
            key = st.secrets.get("GEMINI_API_KEY", "")
        except Exception:
            pass
    if not key:
        try:
            cred_path = "credentials.json"
            with open(cred_path, encoding="utf-8") as f:
                key = json.load(f).get("genai_api_key", "")
        except Exception:
            pass
    if not key:
        raise RuntimeError("Faltou a GEMINI_API_KEY (env var, secrets ou credentials.json).")
    _CLIENT = genai.Client(api_key=key)
    return _CLIENT

UFS = ['AC','AL','AP','AM','BA','CE','DF','ES','GO','MA','MT','MS','MG','PA','PB',
       'PR','PE','PI','RJ','RN','RS','RO','RR','SC','SP','SE','TO']


BRT = timezone(timedelta(hours=-3))

# Só entram notícias publicadas nos últimos N dias (cobre as duas rodadas diárias
# e o fuso). Ajustável pelo secret NOTICIAS_JANELA_DIAS.
JANELA_DIAS = int(os.getenv("NOTICIAS_JANELA_DIAS", "2"))


def _parse_data(pubdate):
    """Data do RSS -> datetime em BRT, ou None se não der pra ler."""
    if not pubdate:
        return None
    try:
        return parsedate_to_datetime(pubdate).astimezone(BRT)
    except Exception:
        return None


def _formatar_data(pubdate):
    """Converte a data do RSS (GMT) para 'dd/mm/aaaa HH:MM' no horário de Brasília."""
    dt = _parse_data(pubdate)
    return dt.strftime("%d/%m/%Y %H:%M") if dt else (pubdate or "")


def _data_planilha(valor):
    """Lê de volta a data no formato que a planilha guarda ('dd/mm/aaaa HH:MM')."""
    try:
        return datetime.strptime(str(valor).strip(), "%d/%m/%Y %H:%M").replace(tzinfo=BRT)
    except Exception:
        return None


def google_news_rss(busca, max_itens=20, tentativas=3):
    """Retorna as notícias recentes de uma busca (título, fonte, data, link).
    Descarta o que for mais antigo que JANELA_DIAS.

    Repete em erro de rede/HTTP: com as buscas em paralelo, uma falha isolada do
    Google deixaria um estado inteiro sem notícia na rodada."""
    q = urllib.parse.quote(busca)
    url = f"https://news.google.com/rss/search?q={q}&hl=pt-BR&gl=BR&ceid=BR:pt-419"
    for tentativa in range(1, tentativas + 1):
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            r.raise_for_status()
            break
        except Exception:
            if tentativa == tentativas:
                raise
            time.sleep(2 * tentativa)
    root = ET.fromstring(r.content)
    corte = datetime.now(BRT) - timedelta(days=JANELA_DIAS)
    itens = []
    for item in root.findall(".//item")[:max_itens]:
        pub = item.findtext("pubDate", "")
        dt = _parse_data(pub)
        if dt and dt < corte:      # notícia velha, ignora
            continue
        fonte = item.find("{*}source")
        itens.append({
            "titulo": item.findtext("title", ""),
            "fonte": fonte.text if fonte is not None else "",
            "data": _formatar_data(pub),
            "link": item.findtext("link", ""),
        })
    return itens


# Limite do Google Notícias (teste de 15/10/2026): a consulta só vale até uns 30
# termos e o resto é ignorado sem aviso. Os blocos de antes perdiam o fim da
# lista (os seis institutos, "declara apoio" e educação, a parte policial). Cada
# bloco abaixo foi testado inteiro em presidente, governador e senador por UF e
# em site:dominio, acrescentando um termo inexistente no fim: com a busca
# inteira, volta zero. Termo novo só entra se esse teste seguir dando zero, e na
# ordem de importância, porque o que passa do limite é o fim.
#
# Os termos de pré-campanha (convenção, pré-candidato, lançamento e registro de
# candidatura, troca de partido, coligação, federação) saíram em 15/10, com o 1º
# turno encerrado, para abrir espaço.

# Bloco 1: pesquisa de opinião (frases genéricas e nomes de institutos, o sinal
# mais forte). Em 16/11 "segundo turno" deu lugar a "aprovação": com a eleição
# encerrada, o que sai é avaliação de governo, e a troca mantém o total de termos.
TERMOS = ('("pesquisa eleitoral" OR "intenção de voto" '
          'OR Datafolha OR Quaest OR Ipec OR AtlasIntel OR "Paraná Pesquisas" '
          'OR "Real Time Big Data" OR aprovação)')

# Bloco 2: o que acontece na campanha: apoio e neutralidade no 2º turno,
# agenda e educação (para pegar crítica sobre política pública de educação). Debate
# e sabatina saíram em 27/10/2026: não há mais eleição pela frente.
# Fica numa busca separada em vez de entrar no bloco 1: o RSS do Google devolve
# no máximo ~20 itens por busca, então um OR gigante faria os termos disputarem
# espaço e ninguém apareceria direito. O Gemini separa depois pelo campo tipo.
TERMOS_CAMPANHA = ('("declara apoio" OR "anuncia apoio" OR neutralidade '
                   'OR comício OR caravana OR palanque '
                   'OR educação)')

# Bloco 3: o que sai do calendário de campanha e ainda assim mexe com a disputa:
# impugnação de candidatura e fato com potencial impacto eleitoral. Os dois vieram
# da pauta que a Jessica fechou com o Fe (01/09) e ficam juntos porque partilham o
# vocabulário jurídico-policial; quem separa depois é o campo tipo.
TERMOS_FATO = ('(cassação OR inelegibilidade OR "recurso ao TSE" '
               'OR "operação da PF" OR denúncia OR investigado OR impugnação)')

# Bloco 4: visita de presidenciável no estado. Não depende do cargo em disputa,
# então roda uma busca por estado em vez de uma por cargo × estado (seriam três
# iguais). Sem o prefixo "eleições 2026" de propósito: matéria de visita quase
# nunca traz a expressão, e o estado por extenso é o que o RSS entende ("Lula
# visita o Amapá" não casa com "AP").
TERMOS_VISITA = ('(Lula OR "Flávio Bolsonaro" OR presidenciável) '
                 '(visita OR desembarca OR comício OR caravana OR viagem '
                 'OR inauguração OR palanque OR "agenda no estado")')

# Bloco 5: transição de governo nos estados, nas pastas de PASTAS_TRANSICAO
# (08/10/2026, ampliado em 15/10). Como a visita, não depende do cargo e roda uma
# busca por estado, com o nome por extenso. A busca traz só o momento (equipe de
# transição, secretariado, governador eleito, secretário novo); a pasta fica com
# o modelo e com a trava cita_pasta_da_transicao. Teste de 15/10: o Google
# Notícias ignora o que passa de uns 30 termos, e a versão de 08/10, com o grupo
# das pastas no fim, voltava o mesmo resultado com ou sem esse grupo. Seis termos
# cabem com o nome de UF mais comprido e com site:dominio.
TERMOS_TRANSICAO = ('("equipe de transição" OR secretariado '
                    'OR "governador eleito" OR "governadora eleita" '
                    'OR "novo secretário" OR "nova secretária")')

# Transição federal (27/10/2026): Lula reeleito, sem troca de governo, mas com
# reforma ministerial. Duas buscas nacionais; testadas em 27/10, trazem ministro
# cotado para a Fazenda, nova Esplanada e ministro que fica. A UF fica vazia.
# A terceira pega o escalão de baixo do ministro (secretário-executivo,
# secretário nacional, FNDE e Inep) nos ministérios da lista do DOU; sem ela,
# troca de secretário nacional só entrava se a notícia falasse em ministro. O
# gov.br sai porque é agenda de rotina, e o ato oficial já vem pelo monitor do DOU.
BUSCAS_TRANSICAO_FEDERAL = [
    'Lula ("reforma ministerial" OR "novo ministro" OR "nova ministra" '
    'OR "deixa o ministério" OR "cotado para o ministério" OR "segundo mandato")',
    '("Lula 4" OR "quarto mandato") (ministério OR Esplanada OR ministro OR ministra)',
    '("Ministério da Educação" OR MEC OR "Ministério da Saúde" '
    'OR "Ministério do Desenvolvimento Social" OR "Ministério das Mulheres" '
    'OR "Ministério do Esporte" OR "Ministério do Trabalho") '
    '("secretário nacional" OR "secretária nacional" OR "secretário-executivo" '
    'OR "secretária-executiva" OR "presidente do FNDE" OR "presidente do Inep") '
    '(nomeado OR nomeada OR deixa OR exonerado OR exonerada OR assume) -site:gov.br',
]

# STF (30/11/2026): até aqui a notícia da Corte só entrava de carona nas outras
# buscas (59 de 1.789 linhas da aba, metade em "outro"). Três buscas nacionais, da
# vaga, dos julgamentos e dos ministros, testadas inteiras no limite de termos. O
# when:2d troca a ordem por relevância do Google, que nos 20 primeiros trazia
# metade de notícia velha, por só o que cabe na janela.
BUSCAS_STF = [
    '(STF OR "Supremo Tribunal Federal") (vaga OR indicação OR indicado OR indicada '
    'OR cotado OR cotada OR sabatina OR "novo ministro" OR "nova ministra") when:2d',
    'STF (julgamento OR julga OR plenário OR decide OR decisão OR liminar OR súmula '
    'OR "pedido de vista" OR inconstitucional OR pauta OR suspende) when:2d',
    '(ministro OR ministra OR presidente) (STF OR Supremo) (Fachin OR Moraes OR Gilmar '
    'OR Dino OR Zanin OR Toffoli OR Fux OR Mendonça OR "Nunes Marques" '
    'OR "Cármen Lúcia") when:2d',
]

# Pauta local que já virou ativo da disputa em um estado e não sai por termo
# genérico. Uma busca a mais por UF listada; para acrescentar outra, é só somar
# a chave da UF com os termos entre parênteses.
PAUTAS_UF = {
    "AP": '("Margem Equatorial" OR "exploração de petróleo" OR Petrobras)',
}

# Nome do estado por sigla, a partir do NOME_UF (que já vem com a grafia
# acentuada antes da sem acento em todo par).
UF_NOME = {}
for _nome, _sigla in NOME_UF.items():
    UF_NOME.setdefault(_sigla, _nome)

BLOCOS_CARGO = (TERMOS, TERMOS_CAMPANHA, TERMOS_FATO)
# Nos sites regionais o site: já diz o estado e o cargo não entra na busca, então
# os blocos de visita e de transição rodam iguais aos outros.
BLOCOS = BLOCOS_CARGO + (TERMOS_VISITA, TERMOS_TRANSICAO)


def gerar_buscas(cargos=('presidente', 'governador', 'senador')):
    buscas = []
    for termos in BLOCOS_CARGO:
        for cargo in cargos:
            if cargo == 'presidente':        # presidente é nacional, sem UF
                buscas.append(f"eleições 2026 presidente {termos}")
            else:
                buscas += [f"eleições 2026 {cargo} {uf} {termos}" for uf in UFS]
    buscas += [f"{UF_NOME[uf]} {TERMOS_VISITA}" for uf in UFS]
    buscas += [f"{UF_NOME[uf]} {TERMOS_TRANSICAO}" for uf in UFS]
    buscas += BUSCAS_TRANSICAO_FEDERAL
    buscas += BUSCAS_STF
    buscas += [f"eleições 2026 {UF_NOME[uf]} {pauta}"
               for uf, pauta in PAUTAS_UF.items()]
    return buscas


def _buscar_em_paralelo(buscas, workers=None):
    """Roda as buscas em threads e devolve [(busca, itens)] NA ORDEM PEDIDA.

    A ordem importa porque quem chama deduplica por título ficando com a
    primeira ocorrência: mantendo a ordem das buscas, a notícia fica sempre
    atribuída à mesma busca, rodada após rodada.
    """
    buscas = list(buscas)

    def _uma(busca):
        try:
            return google_news_rss(busca)
        except Exception as e:
            print(f"erro em '{busca}': {e}")
            return []

    with ThreadPoolExecutor(max_workers=workers or WORKERS_RSS) as ex:
        return list(zip(buscas, ex.map(_uma, buscas)))


def coletar(cargos=('presidente', 'governador', 'senador')):
    """Roda todas as buscas e junta as notícias, sem repetir título."""
    vistos, resultado = set(), []
    for busca, itens in _buscar_em_paralelo(gerar_buscas(cargos)):
        for it in itens:
            chave = it['titulo'].strip().lower()
            if chave and chave not in vistos:
                vistos.add(chave)
                it['busca'] = busca
                resultado.append(it)
    return resultado


def _decodificou(decoded: dict) -> bool:
    """A 0.2.1 do googlenewsdecoder (20/09/2026) trocou 'status': True por
    'success': 'True', string. Olhando só 'status', toda decodificação parecia
    falha: de 21/09 em diante nenhuma notícia teve texto nem URL real."""
    return decoded.get("status") is True or str(decoded.get("success")).lower() == "true"


# Palavras que não dizem de que trata a manchete, fora da conta de _texto_bate().
_PALAVRAS_VAZIAS = set("""para pelo pela pelos pelas como mais entre sobre apos ate diz
afirma sera esta estao seus suas dele dela isso essa esse este quem qual quando onde
porque ainda depois antes contra veja saiba novo nova anos""".split())


def _palavras_chave(texto) -> set:
    return {p for p in re.findall(r"[a-z0-9]{4,}", _sem_acento(str(texto or "")).lower())
            if p not in _PALAVRAS_VAZIAS}


def _texto_bate(titulo, texto) -> bool:
    """O texto extraído é da matéria da manchete? Em blogs (Blog do Magno, Blog do
    BG, Acorda Cidade) a extração pega outro post da página: em 25/10 "Cadu de Lula
    vence o segundo turno" saiu com o texto do plano de Lula e virou alerta de
    educação. Na aba, 145 de 4.795 textos tinham menos de 20% das palavras da
    manchete no começo, e quase todos eram outra matéria, newsletter ou horóscopo."""
    chave = _palavras_chave(re.sub(r"\s+-\s+[^-]+$", "", str(titulo or "")))
    if len(chave) < 3 or not texto:
        return True
    return len(chave & _palavras_chave(texto[:2500])) / len(chave) >= 0.2


def _ler_pagina(url: str, limite: int = 6000, titulo: str = "") -> tuple[str, str]:
    """Devolve (texto do artigo, URL real) por trás do link do Google Notícias.

    O <link> do RSS (news.google.com/rss/articles/...) não é o artigo: é uma
    página de redirecionamento via JavaScript. Um navegador executa o JS e
    cai no site real; um requests.get() direto só pega a casca do Google,
    sem o texto da notícia. Por isso decodifica pra URL real (gnewsdecoder,
    mesmo truque usado pra esse tipo de link) antes de extrair — mesmo padrão
    do repo googlenews, usando newspaper3k pra extração (mais robusto que
    tirar tag na unha, lida melhor com a variedade de sites de notícia).

    A URL real vale por si: é ela que vai no alerta de WhatsApp e no email, no
    lugar do endereço news.google.com/rss/articles/... , que é comprido, opaco e
    não abre direto em alguns aparelhos.

    Falha em qualquer etapa (decodificação, paywall, bloqueio, timeout) só volta
    texto vazio e a URL que deu pra apurar; quem chama cai de volta pra
    classificar só pela manchete."""
    if not url or not url.startswith("http"):
        return "", ""
    try:
        decoded = gnewsdecoder(url, interval=1)
        url_real = decoded.get("decoded_url") if _decodificou(decoded) else url
    except Exception:
        url_real = url
    url_real = url_real or url
    try:
        art = Article(url_real, language="pt")
        art.download()
        art.parse()
        texto = (art.text or "").strip()[:limite]
        # texto de outra matéria classifica pior que só a manchete
        return (texto if _texto_bate(titulo, texto) else ""), url_real
    except Exception:
        return "", url_real


# Variações de texto livre que o Gemini gera pra federação/partido, canonicalizadas
# pra sigla oficial em maiúsculas com "/" entre siglas (ex: PSOL/REDE, UNIÃO/PP).
# Ver normalize_partido() no painel (pages/5_Notícias.py) pro mesmo mapeamento,
# aplicado também nos dados antigos que já estão na planilha.
_PARTIDO_ALIAS = {
    "UNIAO": "UNIÃO",
    "UNIÃO BRASIL": "UNIÃO", "UNIAO BRASIL": "UNIÃO",
    "UNIÃO PROGRESSISTA": "UNIÃO/PP", "UNIAO PROGRESSISTA": "UNIÃO/PP",
    "UNIÃO/PROGRESSISTA": "UNIÃO/PP", "UNIAO/PROGRESSISTA": "UNIÃO/PP",
    "FEDERAÇÃO": "", "FEDERACAO": "",
}
_PARTIDO_VAZIO = {"", "NAN", "NONE", "NULL"}


def normalize_partido(raw) -> str:
    v = str(raw or "").strip()
    if not v:
        return ""
    key = re.sub(r"\s*[-/]\s*", "/", v.upper())
    if key in _PARTIDO_VAZIO:
        return ""
    return _PARTIDO_ALIAS.get(key, key)


# Assunto da notícia, independente do status da candidatura. O Gemini responde em
# texto livre, então acento, caixa e variação de escrita são canonicalizados aqui
# para o filtro do painel não virar uma lista de quase-duplicatas (foi o que
# aconteceu com o campo partido).
TIPOS = ("agenda", "pesquisa", "aliança", "apoio", "crítica-educação",
         "proposta-educação", "visita-presidencial", "justiça-eleitoral",
         "justiça-investigações", "articulação-política", "governo-economia",
         "transição", "stf", "outro")
_TIPO_ALIAS = {
    "supremo": "stf", "supremo tribunal federal": "stf",
    "alianca": "aliança", "aliancas": "aliança", "alianças": "aliança",
    "coligacao": "aliança", "coligação": "aliança", "federacao": "aliança",
    "federação": "aliança",
    "apoios": "apoio", "declaracao de apoio": "apoio", "declaração de apoio": "apoio",
    "critica-educacao": "crítica-educação", "critica educacao": "crítica-educação",
    "crítica educação": "crítica-educação", "critica-educação": "crítica-educação",
    "crítica-educacao": "crítica-educação", "educacao": "crítica-educação",
    "educação": "crítica-educação",
    # proposta de educação é o oposto da crítica (o candidato diz o que vai fazer,
    # não ataca o adversário) e é um dos temas de alerta pedidos pelo time
    "proposta-educacao": "proposta-educação", "proposta educacao": "proposta-educação",
    "proposta educação": "proposta-educação", "propostas de educação": "proposta-educação",
    "proposta de educação": "proposta-educação",
    "proposta de governo em educação": "proposta-educação",
    "debates": "debate", "sabatina": "debate", "sabatinas": "debate",
    # visita de presidenciável é separada de agenda: agenda é o compromisso do
    # próprio candidato, visita é o presidenciável entrando no estado dos outros
    "visita": "visita-presidencial", "visita presidencial": "visita-presidencial",
    "visita-presidenciavel": "visita-presidencial",
    "visita de presidenciável": "visita-presidencial",
    "impugnacao": "justiça-eleitoral", "impugnação": "justiça-eleitoral",
    "impugnações": "justiça-eleitoral", "impugnacoes": "justiça-eleitoral",
    "impugnação de candidatura": "justiça-eleitoral",
    "justica-eleitoral": "justiça-eleitoral", "justiça eleitoral": "justiça-eleitoral",
    "justica eleitoral": "justiça-eleitoral",
    "justica-investigacoes": "justiça-investigações", "justiça": "justiça-investigações",
    "justiça e investigações": "justiça-investigações",
    "justiça-investigação": "justiça-investigações",
    "articulacao-politica": "articulação-política", "articulação": "articulação-política",
    "partidos e articulação política": "articulação-política",
    "governo e economia": "governo-economia", "governo": "governo-economia",
    "economia": "governo-economia",
    # nomes até 30/11/2026, quando o fato eleitoral foi dividido por assunto
    "fato-eleitoral": "articulação-política", "fato eleitoral": "articulação-política",
    "impacto eleitoral": "articulação-política",
    "fato com impacto eleitoral": "articulação-política",
    "registro de candidatura": "justiça-eleitoral",
    "transicao": "transição", "transição de governo": "transição",
    "transicao de governo": "transição", "secretariado": "transição",
    "agendas": "agenda", "agenda de campanha": "agenda",
    "pesquisas": "pesquisa", "pesquisa eleitoral": "pesquisa",
}


# Manchete que cita a Corte pelo nome. Só o título conta: no corpo, o STF aparece
# em metade da cobertura política. "Supremo" sozinho precisa do artigo para não
# casar com Supremo Tribunal Militar nem com nome próprio.
_RE_TITULO_STF = re.compile(
    r"\bstf\b|\bsupremo tribunal federal\b"
    r"|\b(?:o|ao|do|no|pelo)\s+supremo\b(?!\s+tribunal\s+(?:militar|eleitoral))"
    r"|^supremo\s+(?!tribunal\s+(?:militar|eleitoral))")


def tipo_stf(tipo, titulo) -> str:
    """'outro' e os três assuntos de fato político com o STF na manchete viram 'stf';
    transição para vaga na Corte também.

    Rede para quando o modelo não usa o tipo. O nome do veículo no fim do título
    ("stf noticias") não conta."""
    t = _sem_acento(_titulo_sem_veiculo(titulo)).lower()
    if not _RE_TITULO_STF.search(t):
        return tipo
    if tipo in ("outro", "justiça-investigações", "articulação-política", "governo-economia"):
        return "stf"
    if tipo == "transição" and re.search(r"\b(?:vaga|indica\w*|cotad[oa]s?|nome)\b", t):
        return "stf"
    return tipo


def normalize_tipo(raw) -> str:
    v = str(raw or "").strip().lower()
    if not v or v in _PARTIDO_VAZIO or v.upper() in _PARTIDO_VAZIO:
        return "outro"
    v = _TIPO_ALIAS.get(v, v)
    return v if v in TIPOS else "outro"


_SEM_THINKING_CONFIG = False


def _config_gemini():
    """Orçamento de pensamento do flash. None = deixa o padrão do modelo."""
    global _SEM_THINKING_CONFIG
    if _SEM_THINKING_CONFIG or GEMINI_THINKING_BUDGET < 0:
        return None
    try:
        from google.genai import types
        return types.GenerateContentConfig(
            thinking_config=types.ThinkingConfig(thinking_budget=GEMINI_THINKING_BUDGET)
        )
    except Exception:
        return None


# Status da candidatura. Mesma canonicalização do partido e do tipo: o modelo
# responde em texto livre e escorrega (numa rodada real veio "cobertura general",
# em espanhol, 6 vezes), o que vira quase-duplicata no filtro do painel.
STATUS = ("confirmado", "pré-candidato", "em disputa", "renúncia", "desistência",
          "pesquisa", "cobertura geral", "não relacionado", "indefinido")
_STATUS_ALIAS = {
    "cobertura general": "cobertura geral", "cobertura gerall": "cobertura geral",
    "general coverage": "cobertura geral", "cobertura": "cobertura geral",
    "pre-candidato": "pré-candidato", "pre candidato": "pré-candidato",
    "precandidato": "pré-candidato", "pré candidato": "pré-candidato",
    "nao relacionado": "não relacionado", "não-relacionado": "não relacionado",
    "nao-relacionado": "não relacionado", "not related": "não relacionado",
    "renuncia": "renúncia", "desistencia": "desistência",
}


def normalize_status(raw) -> str:
    v = str(raw or "").strip().lower()
    if not v or v.upper() in _PARTIDO_VAZIO:
        return "indefinido"
    v = _STATUS_ALIAS.get(v, v)
    return v if v in STATUS else "indefinido"


# ─── Régua de alerta ──────────────────────────────────────────────────────────
# Os temas que o time trata como alerta. Os quatro primeiros vieram do prompt do
# agente de monitoramento do Slack; os quatro últimos, da pauta que a Jessica
# fechou com o Fe (01/09) para o que a busca diária tem que cobrir. "Executivo" aqui é só governador ou presidente: pesquisa
# ou apoio para Senado e Câmara não vira alerta, mesmo sendo notícia relevante.
ALERTA_TEMAS = ("pesquisa-executivo", "apoio", "rompimento", "educação",
                "visita-presidencial", "justiça-eleitoral", "justiça-investigações",
                "articulação-política", "governo-economia", "transição", "stf")
# O que até 30/11/2026 era um tema só, "fato-eleitoral", e respondia por 59% dos
# alertas de novembro. A régua de quem vira alerta é a mesma para os três e a
# chave de deduplicação segue única (chave_alerta): o mesmo fato classificado em
# assuntos diferentes por dois veículos continua sendo um alerta só.
TEMAS_FATO = ("justiça-investigações", "articulação-política", "governo-economia")
_TEMA_ALIAS = {
    "pesquisa": "pesquisa-executivo", "pesquisa executivo": "pesquisa-executivo",
    "pesquisa-eleitoral": "pesquisa-executivo", "pesquisa eleitoral": "pesquisa-executivo",
    "apoios": "apoio", "aliança": "apoio", "alianca": "apoio",
    "apoio e aliança": "apoio", "apoio/aliança": "apoio",
    "rompimentos": "rompimento", "rompimento de aliança": "rompimento",
    "rompimento de alianca": "rompimento",
    "debates": "debate", "sabatina": "debate", "sabatinas": "debate",
    "debate e sabatina": "debate", "debate ou sabatina": "debate",
    "visita": "visita-presidencial", "visita presidencial": "visita-presidencial",
    "visita-presidenciavel": "visita-presidencial",
    "visita de presidenciável": "visita-presidencial",
    "impugnacao": "justiça-eleitoral", "impugnação": "justiça-eleitoral",
    "impugnações": "justiça-eleitoral", "impugnacoes": "justiça-eleitoral",
    "impugnação de candidatura": "justiça-eleitoral",
    "justica-eleitoral": "justiça-eleitoral", "justiça eleitoral": "justiça-eleitoral",
    "justica eleitoral": "justiça-eleitoral",
    "justica-investigacoes": "justiça-investigações", "justiça": "justiça-investigações",
    "justiça e investigações": "justiça-investigações",
    "justiça-investigação": "justiça-investigações",
    "articulacao-politica": "articulação-política", "articulação": "articulação-política",
    "partidos e articulação política": "articulação-política",
    "governo e economia": "governo-economia", "governo": "governo-economia",
    "economia": "governo-economia",
    # nomes até 30/11/2026, quando o fato eleitoral foi dividido por assunto
    "fato-eleitoral": "articulação-política", "fato eleitoral": "articulação-política",
    "impacto eleitoral": "articulação-política",
    "fato com impacto eleitoral": "articulação-política",
    "acontecimento": "articulação-política",
    "supremo": "stf", "supremo tribunal federal": "stf",
    "transicao": "transição", "transição de governo": "transição",
    "transicao de governo": "transição", "transição-educação": "transição",
    "transição-saúde": "transição", "secretariado": "transição",
    "educacao": "educação", "proposta-educação": "educação",
    "proposta-educacao": "educação", "proposta educação": "educação",
    "proposta de governo em educação": "educação", "crítica-educação": "educação",
    "critica-educacao": "educação",
}

# O tema de educação muda o cabeçalho do alerta ("EixoGov | Educação" no lugar de
# "EixoGov | Eleições"), que é como o time separa os dois envios.
TEMAS_EDUCACAO = ("educação",)

# Temas que escapam da trava de cargo do executivo em aplicar_regra_alerta. Em
# debate e em fato eleitoral o cargo que o modelo devolve é o de quem falou ou de
# quem está no meio do caso, não o da disputa, então travar por cargo derrubaria
# justamente o alerta que o time pediu (o caso do MA é um exemplo: o acusado não
# é candidato ao executivo, o candidato ligado a ele é que interessa).
#
# Transição entra pela mesma razão: quem está na notícia é o secretário que
# entra ou sai, e o cargo dele vem como "outro".
TEMAS_LIVRES_DE_CARGO = TEMAS_EDUCACAO + TEMAS_FATO + ("debate", "justiça-eleitoral", "transição", "stf")
_TEMA_VAZIO = {"", "nenhum", "none", "null", "nan", "não", "nao", "n/a"}

# Só pesquisa desses institutos vira alerta (lista fechada, do prompt do time).
# Ipec e Ibope entram os dois: é a mesma casa antes e depois da troca de nome, e
# manchete regional ainda escreve "Ibope".
INSTITUTOS_PRIORITARIOS = ("Datafolha", "Quaest", "Ipec", "Ibope", "AtlasIntel",
                           "Paraná Pesquisas", "Real Time Big Data")

# Subtemas de educação que contam como proposta de governo.
SUBTEMAS_EDUCACAO = ("tempo integral", "educação profissional", "educação tecnológica",
                     "alfabetização", "escolas cívico-militares", "anos finais")

CARGOS_EXECUTIVO = ("governador", "vice-governador", "presidente")


def _chave_texto(valor) -> str:
    """Minúsculas, sem acento e sem pontuação: 'Paraná Pesquisas' -> 'paranapesquisas'."""
    return re.sub(r"[^a-z0-9]", "", _sem_acento(valor).lower())


_INSTITUTOS_CHAVE = {_chave_texto(i) for i in INSTITUTOS_PRIORITARIOS}
_INSTITUTOS_CHAVE.add("rtbd")   # como o Real Time Big Data às vezes aparece


def normalize_tema(raw) -> str:
    v = str(raw or "").strip().lower()
    if v in _TEMA_VAZIO:
        return ""
    v = _TEMA_ALIAS.get(v, v)
    return v if v in ALERTA_TEMAS else ""


def instituto_prioritario(raw) -> str:
    """Devolve o nome canônico do instituto, ou '' se não for da lista fechada.

    Compara por chave sem acento nem espaço e aceita o nome dentro de uma frase
    ("pesquisa Quaest/Genial"), porque o Gemini às vezes devolve o texto do jeito
    que estava na manchete em vez do nome seco.
    """
    chave = _chave_texto(raw)
    if not chave:
        return ""
    for nome in INSTITUTOS_PRIORITARIOS:
        if _chave_texto(nome) in chave:
            return nome
    return "Real Time Big Data" if "rtbd" in chave else ""


# Pastas acompanhadas na transição (lista da Eduarda, 15/10/2026). A chave é o
# nome que vai para o prompt; o valor, os radicais sem acento que a trava procura
# depois de "secretaria de", "pasta da" etc. Entram os nomes que os estados usam
# para a mesma pasta (Mulher para Igualdade de Gênero, Desenvolvimento Social
# para Assistência Social, Finanças para Fazenda).
PASTAS_TRANSICAO = {
    "Saúde": r"saude",
    "Educação": r"educacao",
    "Planejamento e Gestão": r"planejamento|gestao",
    "Direitos Humanos": r"direitos humanos",
    "Igualdade de Gênero": r"igualdade de genero|mulher(?:es)?",
    "Igualdade Racial": r"igualdade racial",
    "Fazenda e Orçamento": r"fazenda|orcamento|financas",
    "Cultura": r"cultura",
    "Ciência e Tecnologia, Educação Profissional e Ensino Superior":
        r"ciencia|tecnologia|educacao profissional|ensino superior",
    "Esportes": r"esportes?",
    "Primeira Infância": r"primeira infancia",
    "Assistência Social ou Proteção Social":
        r"assistencia social|protecao social|desenvolvimento social",
}
PASTAS_TRANSICAO_TEXTO = "; ".join(PASTAS_TRANSICAO)

# Trava do alerta de transição. Na primeira rodada com o tema (08/10/2026, 10h45)
# saíram 32 alertas e 20 eram transição em geral: equipe anunciada, cronograma,
# governador que reúne o secretariado, sem nenhuma pasta acompanhada na notícia.
# O modelo lia "transição" e marcava. A condição é estrutural (a notícia nomeia a
# secretaria, o secretário ou a pasta?), então fica em código, como a do
# instituto nas pesquisas. O nome da área solto não basta: "educação" ou "saúde"
# aparecem em qualquer lista de prioridades de governo. Até três palavras entre
# o "de" e a área, para "Secretaria de Justiça e Direitos Humanos".
_AREAS_TRANSICAO = "|".join(PASTAS_TRANSICAO.values())
_RE_PASTA_TRANSICAO = re.compile(
    rf"secretari[oa]s?\s+(?:\w+\s+){{0,3}}?(?:de|da|do|das|dos)\s+(?:estado\s+d[ae]\s+)?"
    rf"(?:[\w,]+\s+){{0,3}}?(?:{_AREAS_TRANSICAO})\b"
    rf"|(?:pasta|area|comando|titular)\s+(?:\w+\s+){{0,2}}?d[aeo]s?\s+(?:{_AREAS_TRANSICAO})\b"
    r"|\b(?:seduc|sefaz|seplag)\b")

# Transição federal (27/10/2026): os ministérios que correspondem às doze
# pastas, somados à lista do monitor do DOU (raspadores/DOU/transicao_dou.py),
# que acrescenta Trabalho, Casa Civil, as unidades e autarquias acompanhadas e o
# desenho ministerial (reforma, criação, fusão ou extinção de ministério, Lei
# 14.600). A trava pede órgão ou unidade da lista dito na notícia, como a
# estadual pede a pasta.
MINISTERIOS_TRANSICAO = {
    "Saúde": r"saude",
    "Educação": r"educacao",
    "Planejamento e Orçamento": r"planejamento",
    "Gestão e Inovação": r"gestao",
    "Direitos Humanos e Cidadania": r"direitos humanos",
    "Mulheres": r"mulheres",
    "Igualdade Racial": r"igualdade racial",
    "Fazenda": r"fazenda",
    "Cultura": r"cultura",
    "Ciência, Tecnologia e Inovação": r"ciencia",
    "Esporte": r"esportes?",
    "Desenvolvimento e Assistência Social": r"desenvolvimento e assistencia social|desenvolvimento social",
    "Trabalho e Emprego": r"trabalho",
}
UNIDADES_TRANSICAO_FEDERAL = (
    "Secretaria de Educação Básica; Secretaria de Educação Profissional e Tecnológica; "
    "Política Nacional Integrada da Primeira Infância; FNDE; INEP; Secretaria Nacional "
    "de Esporte Amador; Secretaria Nacional da Política de Cuidados e Família; "
    "Secretaria Nacional de Assistência Social; Cadastro Único; Secretaria Nacional de "
    "Renda de Cidadania; Secretaria de Atenção Primária à Saúde; Secretaria Nacional "
    "de Autonomia Econômica")
MINISTERIOS_TRANSICAO_TEXTO = "; ".join(MINISTERIOS_TRANSICAO) + "; Casa Civil"
_AREAS_FEDERAL = "|".join(MINISTERIOS_TRANSICAO.values())
_RE_PASTA_FEDERAL = re.compile(
    rf"(?:ministr[oa]s?|ministerios?|pasta)\s+(?:\w+\s+){{0,2}}?(?:de|da|do|das|dos)\s+"
    rf"(?:{_AREAS_FEDERAL})\b"
    r"|\bcasa civil\b|\b(?:mec|mds|fnde|inep|senarc|snas|saps)\b"
    r"|educacao basica|educacao profissional e tecnologica|primeira infancia"
    r"|esporte amador|politica de cuidados|cadastro unico|renda de cidadania|nacional de assistencia social"
    r"|atencao primaria|autonomia economica")
_RE_DESENHO_MINISTERIAL = re.compile(
    r"reforma\s+ministerial|\b14\.?600\b"
    r"|\b(?:cria|criar|criacao|recria|recriar|recriacao|funde|fundir|fusao|extingue|"
    r"extinguir|extincao|desmembra|desmembrar|divide|dividir|divisao)\b[^.]{0,40}\bministerios?\b"
    r"|\bministerios?\b[^.]{0,40}\b(?:criad[oa]s?|recriad[oa]s?|fundid[oa]s?|extint[oa]s?|"
    r"desmembrad[oa]s?|dividid[oa]s?)\b")


def cita_orgao_da_transicao_federal(texto) -> bool:
    t = _sem_acento(texto or "").lower()
    return bool(_RE_PASTA_FEDERAL.search(t) or _RE_DESENHO_MINISTERIAL.search(t))

# Termos que indicam prestação de contas rotineira de gestão atual (não é transição de governo)
_RE_ROTINA_FISCAL = re.compile(
    r"\b(?:secretari[oa]\s+(?:\w+\s+){0,3}?em\s+exercicio|"
    r"disponibilidade\s+de\s+caixa|prestacao\s+de\s+contas|"
    r"relatorio\s+(?:fiscal|de\s+gestao)|audiencia\s+publica\s+na\s+ale)\b")

# Movimentação real de equipe / secretariado de novo governo
_RE_TRANSICAO_EFETIVA = re.compile(
    r"\b(?:novo[sa]?\s+secretari[oa]s?|futur[oa]\s+secretari[oa]s?|"
    r"equipe\s+de\s+transicao|coordenador[a]?\s+da\s+transicao|"
    r"novo[sa]?\s+ministr[oa]s?|reforma\s+ministerial|"
    r"cotad[oa]\s+(?:para|a|como)\b|"
    r"anuncia(?:do|da|r)?\s+(?:o\s+)?secretariado|"
    r"reforma\s+administrativa|"
    r"nomea(?:do|da|r)?\s+(?:para\s+a\s+secretaria|secretari[oa]|desses\s+secretarios)|"
    r"assume\s+(?:a\s+pasta|a\s+secretaria|o\s+comando)|"
    r"convite\s+para\s+ser\s+secretari[oa])\b")


def cita_pasta_da_transicao(texto) -> bool:
    return bool(_RE_PASTA_TRANSICAO.search(_sem_acento(texto or "").lower()))


def eh_alerta_transicao_valido(texto, federal=False) -> bool:
    """Garante que a transição cita uma das 12 pastas E tem movimento real de troca/montagem de governo.

    Derruba citações de passagem em prestação de contas fiscal de rotina (ex:
    secretário da Fazenda em exercício apresentando contas quadrimestrais na
    ALEP). Notícia sem UF (federal) passa pela lista federal (ministérios das
    12 pastas mais a lista do DOU): com UF, "Casa Civil" é pasta fora da lista;
    sem UF, está dentro.
    """
    cita = cita_orgao_da_transicao_federal if federal else cita_pasta_da_transicao
    if not cita(texto):
        return False
    t_sem = _sem_acento(texto or "").lower()
    if _RE_ROTINA_FISCAL.search(t_sem) and not _RE_TRANSICAO_EFETIVA.search(t_sem):
        return False
    return True


def aplicar_regra_alerta(dados, texto: str = "", titulo: str = "") -> dict:
    """Confere em código o alerta que o Gemini propôs e derruba o que não passa.

    O modelo lê a notícia e sugere o tema; quem decide é esta função. As condições
    aqui são estruturais (o cargo é do executivo? o instituto é da lista?), então
    não dependem de interpretação e não valem uma segunda chamada de Gemini.

    Assimetria de propósito: pesquisa é estrita (cargo precisa estar explícito e
    ser do executivo, instituto precisa ser um dos sete), os outros três são
    permissivos e só caem quando o cargo é claramente de legislativo. É a regra do
    time: na dúvida entre alertar e não alertar, alerta.
    """
    dados.setdefault("titulo", titulo)   # _uf_relevante olha o título na transição
    tema = normalize_tema(dados.get("alerta_tema"))
    cargo = str(dados.get("cargo") or "").strip().lower()
    instituto = instituto_prioritario(dados.get("instituto"))
    dados["instituto"] = instituto or ""

    abrangencia = str(dados.get("abrangencia") or "").strip().lower()
    if tema == "pesquisa-executivo" and not (cargo in CARGOS_EXECUTIVO and instituto):
        tema = ""
    elif tema == "pesquisa-executivo" and cargo == "presidente" and abrangencia == "estadual":
        # Pedido do time (Marcela, 10/08): pesquisa presidencial recortada por um
        # estado não é alerta. Alerta de pesquisa é governador na UF dele e
        # presidente no Brasil inteiro.
        tema = ""
    elif tema and tema not in TEMAS_LIVRES_DE_CARGO and cargo and cargo not in CARGOS_EXECUTIVO:
        # educação, debate e fato eleitoral escapam da trava de cargo (ver
        # TEMAS_LIVRES_DE_CARGO): nesses três o cargo que o modelo devolve é o de
        # quem falou ou de quem está no caso, não o da disputa
        tema = ""
    if dados.get("tipo") == "stf":
        # O STF tem seção própria (30/11/2026) e não depende de candidato na
        # notícia. Antes das travas de fato, que derrubam "vaga no STF".
        if tema in TEMAS_FATO:
            tema = "stf"
        # "Não relacionado" some do painel, e manchete da Corte às vezes não cita
        # político, partido nem estado.
        if dados.get("status") == "não relacionado":
            dados["status"] = "cobertura geral"
    if dados.get("status") == "não relacionado":
        tema = ""

    if not titulo:
        titulo = str(dados.get("titulo") or "")
    if not titulo and "Manchete: " in texto:
        try:
            titulo = texto.split("Manchete: ", 1)[1].split("\n", 1)[0]
        except Exception:
            titulo = ""

    texto_norm = _sem_acento(texto or "").lower()
    titulo_norm = _sem_acento(titulo or "").lower()
    conteudo_norm = f"{titulo_norm} {texto_norm}"
    candidato = str(dados.get("candidato") or "").strip()
    cand_norm = _sem_acento(candidato).lower()

    if tema == "transição" and not eh_alerta_transicao_valido(texto, federal=not _uf_relevante(dados)):
        tema = ""

    # Trava de Fato Eleitoral e Impugnação:
    # (1) Votações rotineiras do Congresso (ex.: escala 6x1) não são fato eleitoral do executivo
    # (2) Vagas administrativas em Tribunais de Contas (TCE) ou STF não mexem com a disputa do executivo
    # (3) Fato precisa ter um candidato nominalmente vinculado
    if tema == "justiça-eleitoral" and cargo and cargo not in CARGOS_EXECUTIVO:
        # Registro, mandato ou diplomação de quem não é do executivo já não era
        # alerta quando o tema se chamava impugnação. Contas e multas passam.
        if re.search(r"\b(?:registro|impugna|cassa|diploma|inelegi|indefer|nova eleicao|novas eleicoes)",
                     titulo_norm):
            tema = ""

    if tema in TEMAS_FATO + ("justiça-eleitoral",):
        if re.search(r"\b6\s*[xX]\s*1\b", conteudo_norm) or "jornada de trabalho" in conteudo_norm or "fim da escala" in conteudo_norm:
            tema = ""
        elif any(p in conteudo_norm for p in ("vaga no tce", "vagas no tce", "vaga de conselheiro", "vagas abertas no tce", "conselheiro do tce", "vaga no stf", "vagas no stf")):
            tema = ""
        elif not candidato:
            tema = ""

    # Trava de Visita Presidencial:
    if tema == "visita-presidencial":
        # Visita pessoal ou familiar (ex: visita a familiar preso ou em hospital no DF)
        if any(p in conteudo_norm for p in ("visita bolsonaro", "visita o pai", "visita ao pai", "visitar o pai")):
            tema = ""
        else:
            # Em colunas com notas múltiplas, a manchete precisa ter conexão mínima com política ou o candidato
            termos_politicos_titulo = (
                "lula", "flavio", "bolsonaro", "eleicao", "eleicoes", "segundo turno",
                "2o turno", "2º turno", "campanha", "comicio", "caravana", "palanque",
                "presidente", "presidenciavel", "visita", "agenda",
            )
            if not any(t in titulo_norm for t in termos_politicos_titulo) and (not cand_norm or cand_norm not in titulo_norm):
                tema = ""

    dados["alerta_tema"] = tema
    dados["alerta"] = "sim" if tema else "não"
    return dados


def _cargo_do_fato(n) -> str:
    """Cargo do classificador, mas Lula e Flávio Bolsonaro contam sempre como presidente.

    Depois do 2º turno o modelo passou a dar a Flávio cargo de senador ou "outro"
    e a UF de quem publicou: em 27/10 a investigação da PF sobre a viagem dele saiu
    como alerta separado em MS, AP, BA, MA, SP, AC, AL, RJ e DF, todos marcados
    "Subnacional". O fato é nacional, então a régua é a de presidente.
    """
    if _e_presidenciavel(n.get("candidato")):
        return "presidente"
    return str(n.get("cargo") or "").strip().lower()


def _e_presidenciavel(candidato) -> bool:
    """Lula ou Flávio Bolsonaro pelo nome inteiro: "Cadu de Lula", governador
    eleito do RN, não é o presidente (em 27/10 virou "Gov. Federal")."""
    cand = " ".join(re.findall(r"[a-z]+", _sem_acento(candidato or "").lower()))
    return (cand in ("lula", "presidente lula", "luiz inacio lula da silva", "lula da silva")
            or cand.startswith("luiz inacio") or "flavio bolsonaro" in cand)


# Título que fala do governo federal: ministro, ministério (não o Ministério
# Público), Esplanada, reforma ministerial, "Lula 4". Transição com esse título é
# federal mesmo que o modelo dê a UF de quem é cotado: "Rafael Fonteles é cotado
# para a Fazenda" saiu como PI em 26/10.
_TERMOS_LULA_FEDERAL = (
    r"(?:(?:formacao|montagem|composicao)\s+d[eo]\s+(?:novo\s+|proximo\s+)?governo"
    r"|proximo governo|novo governo|quarto governo|lotear|stf|centrao|casa civil"
    r"|ajuste fiscal|pacote fiscal|posse presidencial|posse de lula|sobreaviso"
    r"|equipe economica|haddad|durigan|moretti|dino|alckmin|janja)"
)
_RE_TITULO_FEDERAL = re.compile(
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
    # "Cotado para Fazenda" sem a palavra ministério; a secretaria estadual e a
    # "Fazenda do Rio" não contam.
    r"|(?<!secretaria da )(?<!secretario da )(?<!secretaria de )(?<!secretario de )(?<!de estado da )"
    r"\bfazenda\b(?!\s+(?:estadual\b|(?:do|de|da)\s+(?:estado|estadual|rio|sao paulo|minas|bahia|parana|goias|pernambuco|ceara|para|piaui|maranhao|alagoas|sergipe|paraiba|amazonas|acre|amapa|roraima|rondonia|tocantins|mato grosso|espirito santo|santa catarina|distrito federal|df|rs|sp|rj|mg|ba|pe|ce|go|pr|sc|es|ma|pa|pi|al|se|pb|am|ac|ap|rr|ro|to|mt|ms|rn)\b))")
# Sinal fraco: só faz a notícia federal quando ela não tem UF. "Eduardo Braide e
# a relação com o governo Lula" é do MA.
_RE_TITULO_FEDERAL_FRACO = re.compile(r"\bquarto mandato\b|governo lula")
_RE_CONTEXTO_ESTADUAL = re.compile(
    r"\b(?:no|do|da|em|para o|pelo|na|dos|das)\s+(?:rn|rs|mg|sp|rj|pr|pe|ba|ce|pa|ma|to|ro|rr|ap|am|ac|al|se|pb|pi|go|mt|ms|df|es|sc|minas|rio|parana|pernambuco|bahia|ceara|paraiba|alagoas|sergipe|goias|maranhao|amazonas|amapa|rondonia|roraima|tocantins|santa catarina|sao paulo|espirito santo|natal|recife|salvador|fortaleza|curitiba|porto alegre|belo horizonte)\b"
)


def _e_transicao_federal(n) -> bool:
    if "transição" not in (n.get("alerta_tema"), n.get("tipo")):
        return False
    titulo = _sem_acento(n.get("titulo") or "").lower()
    if _RE_TITULO_FEDERAL.search(titulo) and not _RE_CONTEXTO_ESTADUAL.search(titulo):
        return True
    return bool(not str(n.get("uf") or "").strip() and _RE_TITULO_FEDERAL_FRACO.search(titulo))


def _uf_da_busca(busca) -> str:
    """UF da busca de transição por estado ("espírito santo (\"equipe de
    transição\" OR ...)"), que já diz de que estado é a notícia."""
    busca = str(busca or "")
    for uf, nome in UF_NOME.items():
        if busca == f"{nome} {TERMOS_TRANSICAO}":
            return uf
    return ""


def _uf_relevante(n) -> str:
    """UF que descreve o FATO, não o veículo que publicou.

    O Gemini preenche uf mesmo em notícia nacional: em 10/08 a mesma declaração
    do presidente da Câmara apoiando Lula veio como SP no Metrópoles e RO no
    Diário da Amazônia. Com a UF na chave, o mesmo fato virou dois alertas, e o
    cabeçalho ainda anunciou "Subnacional" numa disputa presidencial.

    Em notícia de presidente a UF só significa alguma coisa quando é pesquisa:
    pesquisa presidencial estadual existe e cada UF é um fato diferente, então
    ali a UF fica.
    """
    uf = str(n.get("uf") or "").strip().upper()
    if n.get("alerta_tema") == "stf":   # a Corte é nacional; a UF vinha do veículo
        return ""
    if uf in ("", "NAN", "NONE", "NULL") or _e_transicao_federal(n):
        return ""
    cargo = _cargo_do_fato(n)
    if cargo != "presidente":
        return uf
    # Em visita de presidenciável a UF é o fato inteiro (Lula na Bahia), então
    # fica mesmo com cargo='presidente'.
    if n.get("alerta_tema") not in ("pesquisa-executivo", "visita-presidencial"):
        return ""
    if n.get("alerta_tema") == "visita-presidencial":
        return uf
    # Pesquisa presidencial: a UF só entra se a pesquisa for estadual mesmo. Um
    # levantamento nacional publicado por site de Pernambuco saiu como
    # "Subnacional | PE" em 10/08, porque a UF veio de quem publicou.
    return uf if str(n.get("abrangencia") or "").strip().lower() == "estadual" else ""


CHAVE_STF = "stf|||"


def chave_alerta(n) -> str:
    """Identifica o FATO, não a notícia: mesmo tema, UF, cargo e candidato.

    Serve pra não alertar duas vezes quando a mesma pesquisa ou o mesmo apoio sai
    em dois veículos, com títulos e links diferentes.

    Sem nome de candidato não dá pra dizer que dois textos falam do mesmo fato, e
    colapsar por (tema, UF, cargo) engoliria notícias distintas. Nesse caso a
    chave leva o título, ou seja, não deduplica nada além do que a deduplicação
    por título já pega.
    """
    if not n.get("alerta_tema"):
        return ""
    cand = _chave_texto(n.get("candidato"))
    tema = n.get("alerta_tema")
    # O nome que o modelo escolhe varia (Fachin, Lula ou o cotado na mesma
    # notícia), então no STF quem separa os fatos é só a manchete (mesmo_fato).
    if tema == "stf":
        return CHAVE_STF
    # Chave com o nome antigo: um fato só, qualquer que seja o assunto escolhido,
    # e as chaves já gravadas na aba continuam valendo.
    tema = ("fato-eleitoral" if tema in TEMAS_FATO
            else "impugnação" if tema == "justiça-eleitoral" else tema)
    partes = [tema, _uf_relevante(n), _cargo_do_fato(n),
              cand or f"titulo:{_chave_texto(n.get('titulo'))[:60]}"]
    # Pesquisa é identificada pelo instituto: Quaest e Datafolha no mesmo dia são
    # dois fatos. Sem ele, 22% das pesquisas rebaixadas até 24/09 eram de outro
    # instituto que o alerta de origem.
    if n.get("alerta_tema") == "pesquisa-executivo":
        partes.append(_chave_texto(n.get("instituto")))
    return "|".join(partes)


def classificar_com_gemini(titulo, trecho="", uf_dica=""):
    """Lê a manchete (e trecho do artigo) e extrai os campos estruturados (JSON) via Gemini."""
    contexto = f"Manchete: {titulo}"
    if trecho:
        contexto += f"\n\nTrecho do artigo: {trecho}"

    prompt = (
        "Você é um analista eleitoral especializado nas eleições brasileiras de 2026.\n"
        "Analise o conteúdo abaixo e extraia as informações em JSON com exatamente estes campos:\n\n"
        "{\n"
        '  "candidato": "Nome, apelido ou sobrenome de UMA ÚNICA pessoa, como aparece no texto (ex: \'Tarcísio\', \'Lula\', \'Romeu Zema\'). Se a notícia citar vários políticos, escolha só o mais central ao tema da manchete — nunca liste mais de um nome no campo. Use null se nenhum nome próprio de político aparecer",\n'
        '  "cargo": "governador | senador | presidente | vice-governador | outro | null",\n'
        '  "uf": "Sigla do estado (ex: SP, RJ, MG) ou null se cargo federal ou não identificado",\n'
        '  "partido": "Sigla oficial do partido em maiúsculas (ex: PT, PL, MDB). Se for federação, siglas separadas por \'/\' (ex: PSOL/REDE, UNIÃO/PP). null se não mencionado",\n'
        '  "status": "confirmado | pré-candidato | em disputa | renúncia | desistência | pesquisa | cobertura geral | não relacionado | indefinido",\n'
        '  "convencao": true ou false — true SOMENTE se a notícia trata diretamente de uma convenção partidária '
        "(data, realização, resultado ou decisão tomada em convenção). Independente do status da candidatura.\n"
        '  "tipo": "agenda | pesquisa | aliança | apoio | crítica-educação | proposta-educação | visita-presidencial | justiça-eleitoral | justiça-investigações | articulação-política | governo-economia | transição | stf | outro",\n'
        '  "instituto": "Nome do instituto de pesquisa, se a notícia trata de pesquisa de opinião '
        "(ex: Datafolha, Quaest, Ipec, AtlasIntel). null se não for pesquisa ou se o instituto não for citado\",\n"
        '  "abrangencia": "Só quando a notícia trata de pesquisa de opinião: \'nacional\' se a pesquisa ouviu o '
        "Brasil inteiro, 'estadual' se ouviu só um estado. Repare que site regional publica pesquisa nacional "
        "o tempo todo: o que vale é quem foi ouvido, não quem publicou. null se não for pesquisa\",\n"
        '  "alerta_tema": "pesquisa-executivo | apoio | rompimento | proposta-educação | visita-presidencial | justiça-eleitoral | justiça-investigações | articulação-política | governo-economia | transição | stf | nenhum",\n'
        '  "confianca": "alto | médio | baixo"\n'
        "}\n\n"
        "Regras de preenchimento:\n"
        "- status='confirmado': candidatura oficializada em convenção partidária ou registro formal\n"
        "- status='pré-candidato': intenção declarada publicamente, sem oficialização ainda\n"
        "- status='em disputa': partido ou coligação ainda decide entre dois ou mais nomes\n"
        "- status='renúncia' ou 'desistência': candidato que retirou ou perdeu a candidatura\n"
        "- status='pesquisa': o tema central da notícia é o resultado ou a divulgação de uma pesquisa de opinião "
        "(intenção de voto, aprovação ou avaliação de governo, cenário para 2030) (ex.: Datafolha, Quaest, Ipec, AtlasIntel, Paraná Pesquisas, Real Time Big Data), trazendo "
        "percentuais. Independente de citar convenção ou o status de alguma candidatura\n"
        "- status='cobertura geral': cita um político, partido ou estado brasileiro e tem a ver com política/eleições "
        "do Brasil, mas não trata do status da candidatura em si nem é sobre uma pesquisa (ex.: declaração, agenda de "
        "campanha, repercussão de um fato político)\n"
        "- status='não relacionado': NÃO cita nenhum político, partido ou estado brasileiro, ou trata de assunto sem "
        "ligação com política brasileira (ex.: notícia de política internacional — Trump, eleições de outro país — "
        "que não menciona nenhum político/partido/estado do Brasil)\n"
        "- Notícia sobre o STF ou ministro dele nunca é 'não relacionado': na falta de outro, use "
        "'cobertura geral'\n"
        "- status='indefinido': é sobre candidatura, mas a manchete é ambígua ou falta informação\n"
        "- Notícia de política internacional só NÃO é 'não relacionado' se citar explicitamente um político, "
        "partido ou estado brasileiro (nesse caso, classifique normalmente pelos outros campos)\n"
        "- convencao é independente de status: uma notícia pode ser status='confirmado' e convencao=true "
        "(candidatura saiu de uma convenção) ou status='cobertura geral' e convencao=true (cobertura do evento "
        "em si, sem falar do status de ninguém)\n"
        "- tipo diz do que a notícia TRATA e é independente de status e de convencao (ex.: status='confirmado' "
        "e tipo='apoio'). Escolha um só, o mais central à manchete:\n"
        "  - tipo='agenda': compromisso de campanha do candidato (comício, caravana, visita, viagem, evento, "
        "encontro com eleitor ou categoria), incluindo o anúncio da agenda e a cobertura do que aconteceu nela\n"
        "  - tipo='pesquisa': resultado ou divulgação de pesquisa de opinião (intenção de voto, aprovação "
        "ou avaliação de governo, cenário para 2030)\n"
        "  - tipo='aliança': composição partidária mudando (coligação, federação, palanque, partido trocando de "
        "lado, racha, rompimento, negociação de chapa, definição de vice)\n"
        "  - tipo='apoio': uma pessoa, partido, entidade ou grupo declara apoio ou endossa publicamente uma "
        "candidatura, sem que isso seja um acordo entre partidos (aí é 'aliança')\n"
        "  - tipo='crítica-educação': as DUAS condições ao mesmo tempo. (1) Quem critica é um candidato ou "
        "pré-candidato (ou a campanha/o vice/o coordenador falando por ele), e o alvo é outro candidato, a "
        "chapa adversária ou a gestão que o adversário defende. Crítica feita por jornalista, colunista, "
        "editorial, sindicato, entidade, especialista ou eleitor NÃO conta. (2) O objeto da crítica é política "
        "pública de educação (escola, professor, creche, ensino médio, alfabetização, merenda, piso do "
        "magistério, tempo integral, universidade, gestão da rede de ensino). Se o candidato critica o "
        "adversário por outro assunto (saúde, segurança, corrupção, economia), use 'outro'\n"
        "  - tipo='proposta-educação': candidato ou pré-candidato apresenta proposta, promessa ou "
        "compromisso de governo na área de educação. É o que ele diz que vai fazer, não ataque ao "
        "adversário (isso é 'crítica-educação')\n"
        "  - tipo='visita-presidencial': Lula, Flávio Bolsonaro ou outro presidenciável "
        "com agenda em um estado (visita, desembarque, comício, caravana, inauguração, "
        "palanque com candidato local), tanto o anúncio quanto a cobertura do que "
        "aconteceu. Agenda institucional em Brasília não conta. Prefira este a 'agenda', "
        "que é o compromisso de campanha do próprio candidato daquela disputa\n"
        "  - tipo='justiça-eleitoral': decisão, processo ou parecer da Justiça Eleitoral ou do "
        "Ministério Público Eleitoral (TSE, TRE, juiz eleitoral): registro, impugnação, cassação, "
        "diplomação, inelegibilidade, resultado questionado, contas de campanha, multa eleitoral\n"
        "  - Os três tipos abaixo são acontecimento que não é campanha e que a notícia liga a um "
        "candidato, eleito, partido ou governo da eleição de 2026. Escolha pelo assunto:\n"
        "  - tipo='justiça-investigações': operação policial, inquérito, denúncia, prisão, "
        "condenação, decisão ou julgamento do STJ, da Justiça comum, do Ministério Público "
        "ou de tribunal de contas, fora da Justiça Eleitoral. Decisão do STF é 'stf'. Indicação "
        "para vaga em outro tribunal é 'articulação-política'\n"
        "  - tipo='articulação-política': movimento de partido, bancada, base ou oposição, "
        "negociação e encontro entre políticos, disputa por presidência de casa legislativa, "
        "indicação para tribunal que não seja o STF, indefinição sobre disputar ou não, declaração ou bate-boca entre "
        "políticos, doença ou morte de político\n"
        "  - tipo='governo-economia': medida, proposta ou ato de governo (federal, estadual ou "
        "municipal), contas públicas, dívida, orçamento, obra, serviço público, estatal, economia "
        "e projeto em votação\n"
        "  - tipo='transição': transição de governo estadual depois da eleição, em "
        "QUALQUER secretaria ou na equipe de transição como um todo: nome anunciado, "
        "confirmado, convidado ou cotado para uma secretaria, secretário que sai ou que "
        "fica, equipe de transição e quem a integra, decreto ou ato oficial da transição, fusão, "
        "divisão, criação ou extinção de secretaria. NÃO é transição a promessa ou o plano "
        "do eleito para a máquina sem nome, cargo ou ato (cortar comissionados, valorizar "
        "servidor, concurso, reajuste, enxugar a máquina): use 'outro'. Vale também para o governo federal no "
        "novo mandato de Lula, reeleito: ministro, secretário-executivo, secretário "
        "nacional ou presidente de autarquia que sai, fica ou é nomeado, nome anunciado, "
        "convidado ou cotado para ministério, reforma ministerial, criação, fusão ou "
        "extinção de ministério; nesse caso uf é null. O tipo vale para todas as pastas; o "
        "alerta_tema 'transição' é mais estrito (ver abaixo)\n"
        "  - tipo='stf': o STF ou um ministro dele é o centro da manchete, com ou sem ligação com a "
        "eleição: vaga, cotado, indicação e sabatina no Senado, pauta e julgamento do plenário ou das "
        "turmas, decisão, liminar, súmula ou pedido de vista, presidência e funcionamento da Corte, "
        "declaração ou conduta de ministro, atrito com Congresso ou governo. Prefira 'stf' a "
        "'justiça-investigações', 'articulação-política', 'governo-economia' e 'transição'. uf é "
        "null, salvo se a decisão trata de um estado específico. Se a Corte só é citada de "
        "passagem, use o tipo do assunto principal. STF não é TSE, TRE nem STJ.\n"
        "  - tipo='outro': não se encaixa em nenhum dos anteriores\n"
        "- confianca='alto': candidato, cargo e UF estão todos explícitos no texto\n"
        "- confianca='médio': algum campo foi inferido com boa certeza pelo contexto\n"
        "- confianca='baixo': muita ambiguidade ou faltam dois ou mais campos principais\n"
        "- Use null (não a string 'null') para campos ausentes\n\n"
        "Régua de alerta (campo alerta_tema). Diz se a notícia merece virar alerta para o cliente, e é "
        "independente de status, tipo e convencao. Aqui 'executivo' significa SOMENTE governador ou "
        "presidente, nunca senador, deputado, prefeito ou vereador:\n"
        "- 'pesquisa-executivo': resultado ou divulgação de pesquisa de opinião sobre presidente ou "
        "governador: aprovação ou avaliação do governo, desempenho do eleito, intenção de voto ou cenário "
        "para 2030. Com a eleição de 2026 encerrada, avaliação de governo é o caso mais comum. Pesquisa "
        "sobre Senado, Câmara ou Assembleia NÃO conta\n"
        "- 'apoio': declaração pública de apoio, endosso ou formação de aliança a favor de um candidato ao "
        "executivo, partindo de partido, dirigente partidário estadual ou nacional, ex-governador, "
        "ex-presidente ou prefeito de capital\n"
        "- 'rompimento': rompimento público de aliança ou retirada de apoio envolvendo candidato ao "
        "executivo e os mesmos atores acima\n"
        "- 'educação': o presidente, um governador (eleito, reeleito ou em exercício), alguém que disputou "
        "o executivo em 2026 ou quem fala pela equipe deles DISSE alguma coisa sobre política de educação, e "
        "a notícia reporta o que foi dito. Vale anúncio, promessa, plano de governo, entrevista, defesa da "
        "própria gestão e crítica à de outro. Assuntos que "
        "contam: tempo integral, educação profissional e tecnológica, alfabetização, escolas "
        "cívico-militares, anos finais do ensino fundamental, Ideb, professores, infraestrutura da rede.\n"
        "  Cobertura de debate conta, mesmo que o debate tenha tratado de vários assuntos, DESDE QUE a "
        "notícia diga o que os candidatos falaram de educação.\n"
        "  Não conta:\n"
        "    · educação citada só como cenário, sem conteúdo (ex.: 'durante o bloco sobre educação, o "
        "candidato se confundiu e elogiou o adversário' é sobre o vacilo, não sobre educação);\n"
        "    · lista de temas do debate sem nenhuma fala de educação reportada;\n"
        "    · perfil, currículo ou trajetória do candidato, ainda que ele seja professor, pedagogo ou "
        "ex-secretário de educação. Ser da área não é falar de política de educação;\n"
        "    · anúncio de debate, sabatina ou entrevista que AINDA VAI acontecer, mesmo que a chamada "
        "diga que educação será um dos temas. O alerta é sobre o que foi dito, não sobre o que será "
        "discutido;\n"
        "    · matéria de jornalista, sindicato ou especialista sobre educação sem candidato na história\n"
        "- 'visita-presidencial': Lula, Flávio Bolsonaro ou outro presidenciável com agenda "
        "em um estado, anunciada ou já realizada. O que interessa é o presidenciável "
        "pisando no estado e com quem ele aparece; agenda institucional em Brasília, "
        "viagem internacional e entrevista sem deslocamento não contam\n"
        "- 'justiça-eleitoral': decisão, processo ou parecer da Justiça Eleitoral ou do Ministério "
        "Público Eleitoral (TSE, TRE) sobre quem disputou a eleição de 2026: registro, impugnação, "
        "cassação, diplomação, inelegibilidade, resultado questionado, contas de campanha, multa\n"
        "- 'justiça-investigações', 'articulação-política' e 'governo-economia': acontecimento que "
        "não é campanha mas mexe com a disputa ou com quem saiu dela. Escolha um dos três pelo "
        "assunto, com as mesmas definições do campo tipo. A régua é a mesma para os três. "
        "Precisa das DUAS coisas ao mesmo tempo:\n"
        "  (1) um fato concreto: acusação, denúncia, operação policial, prisão, condenação, "
        "morte, afastamento, indefinição pública sobre disputar ou não ('fulano ainda não "
        "decidiu se disputa o governo'), ou um tema que virou disputa política no estado "
        "(exploração de petróleo na Margem Equatorial, no Amapá, por exemplo);\n"
        "  (2) ligação com a eleição de 2026 dita na própria notícia: o fato envolve "
        "quem disputou (eleito, reeleito ou derrotado), partido, aliado ou governo que "
        "esteve na disputa, ou o tema foi bandeira de campanha.\n"
        "  Não conta: crime, operação, tragédia ou decisão judicial que a notícia não amarra "
        "a ninguém da disputa; notícia de gestão pública sem candidato na história; "
        "especulação de terceiro sobre o que um político faria\n"
        "- 'transição': a notícia trata da transição de um governo ESTADUAL depois da "
        "eleição de 2026 e diz respeito a uma das secretarias estaduais acompanhadas: "
        f"{PASTAS_TRANSICAO_TEXTO}. Vale também o nome que o estado dá à mesma pasta "
        "(Secretaria da Mulher para Igualdade de Gênero, Desenvolvimento Social para "
        "Assistência Social, Finanças para Fazenda, Justiça e Direitos Humanos). "
        "Vale também o governo federal no novo mandato de Lula (uf null), com outra "
        f"lista: ministro ou secretário-executivo de {MINISTERIOS_TRANSICAO_TEXTO}; "
        f"titular de {UNIDADES_TRANSICAO_FEDERAL}; e o desenho ministerial (reforma "
        "ministerial, criação, fusão, divisão ou extinção de ministério, de qualquer área). "
        "Precisa das DUAS coisas ao mesmo tempo:\n"
        "  (1) é sobre a troca ou a montagem do governo: governador eleito ou reeleito "
        "anuncia, confirma, convida ou sonda alguém para a secretaria; nome cotado para "
        "a pasta; secretário que deixa o cargo ou é mantido; equipe de transição com "
        "responsável ou grupo de trabalho da área; fusão, divisão, criação ou extinção "
        "de secretaria; no federal, o mesmo para ministro, cargo e ministério;\n"
        "  (2) a pasta é uma das acompanhadas, dita na notícia (no federal, órgão ou "
        "unidade da lista federal, ou mudança no desenho dos ministérios). Secretariado "
        "ou ministério anunciado em bloco conta se a notícia traz o nome para uma delas.\n"
        "  Não conta: rotina de gestão da secretaria ou do ministério atual (obra, "
        "programa, greve, licitação) sem ligação com a troca de governo; pastas fora da "
        "lista estadual (Casa Civil, Segurança, Infraestrutura, Agricultura etc.) e "
        "ministério fora da lista federal; secretaria municipal; vaga no STF ou em tribunal; e transição em geral (equipe de transição "
        "anunciada, cronograma, reunião do secretariado, governador que diz que vai "
        "trocar secretários) quando a notícia não nomeia nenhuma das pastas "
        "acompanhadas. Para este tema NÃO vale a regra da dúvida abaixo: sem a pasta dita "
        "na notícia, é 'nenhum'\n"
        "- 'stf': o STF ou um ministro dele é o centro da notícia e há um FATO NOVO, com ou sem ligação "
        "com a eleição. Conta:\n"
        "    · vaga na Corte: indicação, nome escolhido, descartado ou cotado, sabatina e votação no "
        "Senado, declaração de ministro, de Lula ou da cúpula do Congresso sobre a escolha;\n"
        "    · julgamento marcado, iniciado, suspenso ou concluído, decisão, liminar ou súmula com "
        "efeito nacional ou sobre governo, Congresso, estado, município, contas públicas, política "
        "pública (educação, saúde, meio ambiente, trabalho e outras), eleição, partido ou político;\n"
        "    · presidência, regras e funcionamento da Corte, conduta de ministro e atrito com Congresso "
        "ou governo.\n"
        "  Não conta: coluna, editorial, entrevista de analista, perfil e texto explicativo sem fato "
        "novo; processo de particular sem repercussão política; palestra, visita, homenagem e aviso "
        "institucional; quem só comenta ou comemora uma decisão já noticiada; notícia em que o STF é "
        "citado de passagem. Se a notícia se encaixa em 'stf' e em 'justiça-investigações', "
        "'articulação-política' ou 'governo-economia', use 'stf'. TSE e TRE são 'justiça-eleitoral'. "
        "Para este tema também NÃO vale a regra da dúvida abaixo\n"
        "- 'nenhum': todo o resto, inclusive notícia relevante que não se encaixa nos temas acima\n"
        "- Na dúvida entre 'nenhum' e um tema que se encaixa, escolha o tema\n\n"
        "- Responda SOMENTE o objeto JSON, sem texto extra, sem markdown, sem bloco de código\n\n"
        f"{contexto}"
    )
    global _SEM_THINKING_CONFIG
    cfg = _config_gemini()
    try:
        resp = _gemini_client().models.generate_content(
            model=GEMINI_MODEL, contents=prompt, config=cfg)
    except Exception as e:
        if not _SEM_THINKING_CONFIG and cfg and ("thinking" in str(e).lower() or "invalid_argument" in str(e).lower() or "400" in str(e)):
            _SEM_THINKING_CONFIG = True
            print(f"  {GEMINI_MODEL} recusou thinking_config ({e}); seguindo sem ele.")
            resp = _gemini_client().models.generate_content(
                model=GEMINI_MODEL, contents=prompt, config=None)
        else:
            raise
    _registrar_uso(resp)
    texto = (getattr(resp, "text", "") or "").strip()
    texto = texto.replace("```json", "").replace("```", "").strip()
    dados = json.loads(texto)
    # o Gemini às vezes desobedece a instrução e devolve a string "null" em vez
    # do null de JSON de verdade — isso vazava pra planilha como texto "null"
    for campo, valor in list(dados.items()):
        if isinstance(valor, str) and valor.strip().lower() in ("null", "none", "n/a"):
            dados[campo] = None
    dados["partido"] = normalize_partido(dados.get("partido"))
    dados["tipo"] = normalize_tipo(dados.get("tipo"))
    dados["status"] = normalize_status(dados.get("status"))
    # normaliza pra string: bool False vira "" com o _safe() de salvar_no_sheets
    # (False é falsy em Python), o que confundiria "não" com "não preenchido"
    dados["convencao"] = "sim" if dados.get("convencao") is True else "não"
    abrang = str(dados.get("abrangencia") or "").strip().lower()
    dados["abrangencia"] = abrang if abrang in ("nacional", "estadual") else ""
    # UF que a coleta já sabe (site regional, busca de transição do estado) entra
    # antes da regra de alerta, que usa a UF para escolher a trava estadual ou a
    # federal. Transição com título federal fica sem UF.
    dados["titulo"] = titulo
    # STF também não herda a UF do site que publicou: o fato é nacional.
    dados["tipo"] = tipo_stf(dados["tipo"], titulo)
    if (not dados.get("uf") and uf_dica and dados["tipo"] != "stf"
            and not _e_transicao_federal(dados)):
        dados["uf"] = uf_dica
    return aplicar_regra_alerta(dados, contexto, titulo=titulo)


def _classificar_uma(n):
    """Baixa o artigo e classifica uma notícia, no lugar (dict mutado)."""
    trecho, url_real = _ler_pagina(n.get("link", ""), titulo=n.get("titulo", ""))
    n["texto_completo"] = trecho
    n["link_real"] = url_real
    # site regional ou busca de transição do estado: a UF é conhecida e preenche
    # se o Gemini não achou
    dica = n.get("uf_regional") or _uf_da_busca(n.get("busca"))
    n.update(classificar_com_gemini(n["titulo"], trecho, uf_dica=dica))
    return n


def _em_paralelo(itens, tarefa, total_rotulo="classificadas", workers=None,
                 passo=25):
    """Roda `tarefa` sobre `itens` em threads, com log de andamento.

    Erro de um item não derruba o lote: baixar artigo e falar com o Gemini falha
    por motivo isolado (paywall, timeout, cota), e uma rodada tem centenas de
    itens.
    """
    itens = list(itens)
    total = len(itens)
    feitos = [0]
    lock = threading.Lock()

    def _uma(item):
        try:
            tarefa(item)
        except Exception as e:
            print(f"  erro ao classificar: {e}")
        with lock:
            feitos[0] += 1
            if feitos[0] % passo == 0 or feitos[0] == total:
                print(f"[{feitos[0]}/{total}] {total_rotulo}...")

    with ThreadPoolExecutor(max_workers=workers or WORKERS_CLASSIFICACAO) as ex:
        list(ex.map(_uma, itens))
    return itens


def classificar_noticias(noticias):
    """Aplica o Gemini em cada notícia coletada, acrescentando os campos."""
    return _em_paralelo(noticias, _classificar_uma)


# ─── Texto do alerta ──────────────────────────────────────────────────────────
# Mesmo formato do botão de envelope do painel interno (pages/5_Notícias.py):
# quem abre a linha na planilha e quem abre no painel tem que ver o mesmo texto.
# Se mudar aqui, mude lá.
REGRAS_POLITICOS_ALERTA = (
    "Formatação de políticos (obrigatório):\n"
    "- Formato: 'Nome (PARTIDO/UF)'. Use barra, nunca hífen entre PARTIDO e UF.\n"
    "- Escreva a sigla como ela se escreve: PT, PL, PSDB, MDB em maiúsculas, mas "
    "Republicanos, Podemos, Solidariedade, Avante, União Brasil e Cidadania com "
    "inicial maiúscula. Nunca 'REPUBLICANOS'.\n"
    "- Se partido/UF não estiverem na notícia, não invente.\n"
    "- PRIMEIRA menção de um político: use 'Nome (PARTIDO/UF)'. Menções seguintes: só o nome.\n"
)


def _header_alerta(n) -> str:
    """Cabeçalho no formato que o time manda no WhatsApp:

        Alerta | EixoGov | Eleições | Subnacional | MG
        Alerta | EixoGov | Educação | Subnacional | GO
        Alerta | EixoGov | Eleições | Gov. Federal
        Alerta | EixoGov | Transição | Subnacional | PR
        Alerta | EixoGov | STF

    O terceiro campo separa os dois envios que o time faz (eleições e educação).
    O quarto é o escopo: "Gov. Federal" quando o fato é da disputa presidencial,
    e nada quando não deu pra saber a UF de uma disputa estadual, porque afirmar
    o escopo errado é pior do que omitir.
    """
    tema = n.get("alerta_tema")
    assunto = ("Educação" if tema in TEMAS_EDUCACAO
               else "Transição" if tema == "transição" else "Eleições")
    if tema == "stf":
        return "Alerta | EixoGov | STF"
    uf = _uf_relevante(n)
    if uf:
        return f"Alerta | EixoGov | {assunto} | Subnacional | {uf}"
    if _cargo_do_fato(n) == "presidente":
        return f"Alerta | EixoGov | {assunto} | Gov. Federal"
    # Transição sem UF só vira alerta passando pela trava federal
    # (eh_alerta_transicao_valido), então o escopo é o governo federal.
    if tema == "transição":
        return f"Alerta | EixoGov | {assunto} | Gov. Federal"
    return f"Alerta | EixoGov | {assunto}"


def _encurtar_link(url: str) -> str:
    """Encurta no TinyURL, como o time faz à mão. Falhou, devolve a URL inteira:
    link comprido incomoda, link faltando quebra o alerta."""
    if not url or not url.startswith("http"):
        return url
    try:
        r = requests.get("http://tinyurl.com/api-create.php",
                         params={"url": url}, headers=HEADERS, timeout=8)
        curto = r.text.strip()
        return curto if curto.startswith("http") else url
    except Exception:
        return url


# Pede o JSON pelo schema, não só pelo texto do prompt. Sem isso o modelo escreve
# a quebra de parágrafo como quebra de linha de verdade dentro da string, o que é
# JSON inválido: em 10/08 um alerta saiu com o objeto inteiro no lugar do texto.
CONFIG_TITULO_CORPO = {
    "response_mime_type": "application/json",
    "response_schema": {
        "type": "object",
        "properties": {"titulo": {"type": "string"}, "corpo": {"type": "string"}},
        "required": ["titulo", "corpo"],
    },
}

# Última linha de defesa se o JSON vier quebrado mesmo assim: pesca os dois campos
# no texto cru. Melhor um alerta com o título do RSS do que um alerta com chave e
# chaveta no meio do WhatsApp.
_RE_TITULO = re.compile(r'"titulo"\s*:\s*"(.*?)"\s*,\s*"corpo"', re.S)
_RE_CORPO = re.compile(r'"corpo"\s*:\s*"(.*?)"\s*\}?\s*$', re.S)


def _extrair_titulo_corpo(bruto: str) -> tuple[str, str]:
    bruto = bruto.replace("```json", "").replace("```", "").strip()
    if not bruto:
        return "", ""
    try:
        dados = json.loads(bruto)
        return str(dados.get("titulo") or "").strip(), str(dados.get("corpo") or "").strip()
    except Exception:
        pass
    t = _RE_TITULO.search(bruto)
    c = _RE_CORPO.search(bruto)
    if c:
        return ((t.group(1).strip() if t else ""),
                c.group(1).replace("\\n", "\n").strip())
    # nem JSON nem parecido com JSON: era texto corrido mesmo
    return "", bruto


# Siglas que não são sigla: o time escreve Republicanos e Avante, não
# REPUBLICANOS e AVANTE. O modelo copia a caixa do campo partido, que a planilha
# guarda em maiúsculas, e pedir no prompt não resolveu (saiu 'AVANTE/AM' com a
# regra escrita). Corrigir depois é determinístico.
_SIGLAS_MISTAS = {
    "REPUBLICANOS": "Republicanos", "AVANTE": "Avante", "PODEMOS": "Podemos",
    "SOLIDARIEDADE": "Solidariedade", "CIDADANIA": "Cidadania", "NOVO": "Novo",
    "REDE": "Rede", "AGIR": "Agir", "MOBILIZA": "Mobiliza", "MISSÃO": "Missão",
    "UNIÃO": "União Brasil", "UNIAO": "União Brasil",
}
# só dentro de parênteses, onde a sigla é sigla: '(AVANTE/AM)', '(Republicanos)'.
# No texto corrido 'NOVO' e 'REDE' podem ser palavra comum.
_RE_SIGLA = re.compile(r"(?<=[(/])(" + "|".join(_SIGLAS_MISTAS) + r")(?=[)/])")


def _corrigir_siglas(texto: str) -> str:
    return _RE_SIGLA.sub(lambda m: _SIGLAS_MISTAS[m.group(1)], texto or "")


# Ponto final colado na maiúscula seguinte, sem espaço nenhum: foi onde o modelo
# deveria ter aberto o segundo parágrafo e não abriu ("bandeira central.O debate
# reuniu"). Só mexe quando o corpo veio sem nenhuma quebra dupla, ou seja, quando
# a falha é certa; num corpo já separado direito, um ponto colado é erro de
# digitação e não vira parágrafo novo.
_RE_PARAGRAFO_COLADO = re.compile(r"([.!?])([A-ZÀ-ÝÁÉÍÓÚÂÊÔÃÕÇ])")


_RE_FIM_DE_FRASE = re.compile(r"(?<=[.!?])\s+(?=[A-ZÀ-ÝÁÉÍÓÚÂÊÔÃÕÇ])")


def _reparar_paragrafos(corpo: str) -> str:
    """Garante os dois parágrafos que o alerta tem que ter.

    Dois jeitos de o modelo errar isso, os dois vistos em 10/08:
    o ponto colado na maiúscula ("bandeira central.O debate reuniu"), e o texto
    inteiro num parágrafo só (a pesquisa do Pará). No segundo caso a quebra vai
    para a fronteira de frase mais perto do meio, que é onde o fato costuma
    virar desdobramento.
    """
    corpo = (corpo or "").strip()
    if "\n\n" in corpo:
        return corpo
    colado = _RE_PARAGRAFO_COLADO.sub(r"\1\n\n\2", corpo)
    if "\n\n" in colado:
        return colado
    cortes = [m.end() for m in _RE_FIM_DE_FRASE.finditer(corpo)]
    if len(cortes) < 2:      # uma ou duas frases: parágrafo único é o certo
        return corpo
    meio = min(cortes, key=lambda c: abs(c - len(corpo) // 2))
    return corpo[:meio].strip() + "\n\n" + corpo[meio:].strip()


def _titulo_sem_veiculo(titulo: str) -> str:
    """Tira o ' - Veículo' que o Google Notícias cola no fim de toda manchete."""
    return re.sub(r"\s+[-–]\s+[^-–]{2,40}$", "", str(titulo or "").strip()).strip()


def gerar_texto_alerta(n) -> str:
    """Escreve o alerta pronto pra colar no WhatsApp, a partir da notícia já
    classificada. Só roda pros itens com alerta='sim', que são poucos por rodada.

    Sem thinking_config: aqui o modelo está escrevendo, não extraindo campo, e o
    orçamento zerado que barateia a classificação não se justifica em meia dúzia
    de chamadas.
    """
    contexto = "\n".join(filter(None, [
        f"Título: {n.get('titulo', '')}",
        f"Fonte: {n.get('fonte')}" if n.get("fonte") else "",
        f"Data: {n.get('data')}" if n.get("data") else "",
        f"Candidato citado: {n.get('candidato')} ({n.get('partido')})" if n.get("candidato") else "",
        f"UF: {n.get('uf')}" if n.get("uf") else "",
        f"Cargo: {n.get('cargo')}" if n.get("cargo") else "",
        f"Instituto: {n.get('instituto')}" if n.get("instituto") else "",
        f"Trecho do artigo:\n{n.get('texto_completo')}" if n.get("texto_completo") else "",
    ]))
    # O alerta de educação vai num envio separado, e o time escreve pelo ângulo da
    # educação mesmo quando a notícia é a cobertura inteira de um debate. Sem esta
    # instrução o modelo resume o debate todo e a educação some no meio.
    angulo = ""
    if n.get("alerta_tema") in TEMAS_EDUCACAO:
        angulo = (
            "ÂNGULO OBRIGATÓRIO: este alerta é do envio de educação. Título e primeiro "
            "parágrafo tratam do que os candidatos disseram sobre educação, com as "
            "propostas e os números dessa área. O resto da notícia (segurança, saúde, "
            "economia, bate-boca) só entra no segundo parágrafo, e só se sobrar espaço. "
            "Se a notícia mal falar de educação, escreva o pouco que ela traz de "
            "educação em vez de completar com os outros assuntos.\n\n")

    if n.get("alerta_tema") == "transição":
        angulo = (
            "ÂNGULO OBRIGATÓRIO: este alerta é sobre a transição de governo no estado, "
            f"nas pastas acompanhadas ({PASTAS_TRANSICAO_TEXTO}), ou no governo federal, "
            f"nos órgãos acompanhados ({MINISTERIOS_TRANSICAO_TEXTO}; "
            f"{UNIDADES_TRANSICAO_FEDERAL}) e no desenho dos ministérios. "
            "Título e primeiro parágrafo dizem quem "
            "entra, quem sai ou quem cuida da área, com o cargo e a pasta escritos como "
            "estão na notícia, e se o nome está confirmado, convidado ou só cotado. "
            "Não trate como confirmado o que a notícia dá como cotado. Pastas fora "
            "dessa lista, no mesmo anúncio, só entram no segundo parágrafo, e só se sobrar espaço. "
            "Escreva só o que a notícia traz sobre essas pastas: não diga que a "
            "transição 'foca' ou 'prioriza' essas áreas se a notícia não disser, e não "
            "registre o que a notícia NÃO informa (por exemplo, 'sem definir nomes').\n\n")

    if n.get("alerta_tema") == "stf":
        angulo = (
            "ÂNGULO OBRIGATÓRIO: este alerta é sobre o STF. Título e primeiro parágrafo dizem o que "
            "a Corte ou o ministro fez, em que processo ou tema, e em que fase está (marcado, em "
            "votação, suspenso, concluído, liminar). Decisão de um ministro não é decisão do "
            "plenário: diga de quem é. Na vaga da Corte, não trate como escolhido quem a notícia dá "
            "como cotado. Próxima data e placar só se estiverem na notícia. Não relacione com a "
            "eleição se a notícia não relacionar.\n\n")

    prompt = (
        "Você é um analista que produz alertas padronizados para WhatsApp, para uma "
        "consultoria política que acompanha as eleições de 2026.\n"
        "A partir da notícia abaixo, devolve um JSON com exatamente dois campos:\n\n"
        '{"titulo": "...", "corpo": "..."}\n\n'
        "titulo: uma linha, em PT-BR, dizendo o fato principal. É manchete reescrita por "
        "você, não cópia: nunca termine com o nome do veículo, nunca use aspas de citação "
        "no começo. Cite o político central como 'Nome (PARTIDO/UF)' quando isso couber "
        "na linha.\n"
        "corpo: DOIS parágrafos, separados por uma linha em branco, 130 palavras no total "
        "no máximo.\n"
        "  - 1º parágrafo: o fato. Quem fez o quê, quando, onde, e o número principal se "
        "houver. A data vai no formato 'nesta quinta-feira (6)' quando o fato é da mesma "
        "semana; sendo mais antigo, escreva a data seca ('em 27 de julho'). Nunca misture "
        "as duas formas ('nesta segunda-feira (27) de julho' está errado).\n"
        "  - 2º parágrafo: o desdobramento. O que a decisão destrava ou trava, quem fica "
        "de fora, como fica o quadro da disputa depois disso. Se a notícia não trouxer "
        "desdobramento nenhum, use o 2º parágrafo para o detalhe concreto que sobrou "
        "(outros participantes, propostas citadas, próxima etapa) em vez de encher "
        "linguiça.\n\n"
        "Regras dos dois campos:\n"
        "- Factual e direto. Sem opinião, sem especulação, sem adjetivo de torcida, sem "
        "bullets, sem emoji, sem travessão.\n"
        "- Preserve nomes, cargos, datas e números exatamente como na notícia.\n"
        "- Se houver trecho do artigo, baseie os fatos e números nele, é mais completo que "
        "o título. Sem trecho, use só o título e não invente detalhe que não está nele.\n"
        "- Não escreva 'ALERTA' nem repita o cabeçalho: isso é montado fora daqui.\n"
        "- Responda SOMENTE o JSON, sem markdown e sem bloco de código.\n\n"
        f"{angulo}"
        f"{REGRAS_POLITICOS_ALERTA}\n"
        f"NOTÍCIA:\n{contexto}"
    )
    resp = _gemini_client().models.generate_content(
        model=GEMINI_MODEL, contents=prompt, config=CONFIG_TITULO_CORPO)
    _registrar_uso(resp)
    titulo, corpo = _extrair_titulo_corpo(getattr(resp, "text", "") or "")
    if not corpo:
        return ""
    titulo = _corrigir_siglas(titulo or _titulo_sem_veiculo(n.get("titulo")))
    corpo = _reparar_paragrafos(_corrigir_siglas(corpo))
    link = _encurtar_link(n.get("link_real") or n.get("link") or "")
    partes = [f"*{_header_alerta(n)}*",
              datetime.now(BRT).strftime("%d/%m/%Y"),
              "",
              f"*{titulo}*",
              "",
              corpo]
    if link.startswith("http"):
        partes += ["", f"Link: {link}"]
    return "\n".join(partes)


def escrever_alertas(noticias):
    """Preenche 'resumo' com o texto pronto, nos itens marcados como alerta.

    Não sobrescreve resumo que já exista: em notícia nova ele está sempre vazio,
    mas a função também roda em cima de linha que alguém já editou à mão no
    painel, e o texto da pessoa vale mais que o do modelo.
    """
    alvo = [n for n in noticias
            if n.get("alerta") == "sim" and not str(n.get("resumo") or "").strip()]
    if not alvo:
        return noticias

    def _escrever(n):
        n["resumo"] = gerar_texto_alerta(n)

    print(f"{len(alvo)} alerta(s) para escrever...")
    _em_paralelo(alvo, _escrever, total_rotulo="alertas escritos", passo=5)
    return noticias


# ─── Deduplicação por fato ────────────────────────────────────────────────────
JANELA_DEDUP_HORAS = int(os.getenv("NOTICIAS_JANELA_DEDUP_HORAS", "48"))


# Mesma chave não basta para ser o mesmo fato: tema + cargo + candidato junta
# "Lula tenta atrair Centrão" e "Lula recorre a artistas" (os dois 'apoio'). Fora
# pesquisa, a manchete precisa dividir pelo menos esta fração das palavras com um
# alerta de mesma chave. Medido em 24/09 sobre 7 mil rebaixadas: abaixo de 0,12
# quase tudo é outro fato, de 0,2 pra cima quase tudo é o mesmo. Na dúvida, alerta.
LIMIAR_MESMO_FATO = float(os.getenv("NOTICIAS_LIMIAR_MESMO_FATO", "0.15"))
# O topo de 600 linhas (LIMITE_VARREDURA) cobre umas 10 horas de coleta, não 48.
LIMITE_DEDUP = int(os.getenv("NOTICIAS_LIMITE_DEDUP", "5000"))
_PALAVRAS_VAZIAS = set(
    "a o as os e de da do das dos em no na nos nas um uma para por com que se ao aos "
    "sua seu mais apos sobre diz contra entre como ja nao".split())


def _palavras_titulo(titulo) -> frozenset:
    """Palavras de conteúdo da manchete, sem o ' - Veículo' do fim."""
    t = re.sub(r"\s+-\s+[^-]+$", "", str(titulo or ""))
    return frozenset(w for w in re.findall(r"[a-z0-9]+", _sem_acento(t).lower())
                     if len(w) > 2 and w not in _PALAVRAS_VAZIAS)


# Palavras que toda manchete do STF tem. Sem tirá-las, "STF marca para 16 de
# dezembro julgamento sobre big techs" e "STF marca para 11 de dezembro súmula das
# pautas-bomba" passavam do limiar como se fossem o mesmo fato.
_PALAVRAS_STF = frozenset(
    "stf supremo tribunal federal corte plenario ministro ministra ministros julga "
    "julgar julgamento marca marcado analise analisa analisar decide decisao decisoes "
    "vai volta pauta dezembro nesta semana hoje pode podem "
    # nomes que se repetem em fatos diferentes: com eles, a suspensão de emendas de
    # Flávio Bolsonaro (Dino) sumia dentro do caso do passaporte dele
    "lula flavio bolsonaro edson fachin alexandre moraes gilmar mendes dino zanin "
    "toffoli fux mendonca nunes marques carmen lucia".split())

# Como a chave do STF é uma só para qualquer fato, o limiar é mais alto.
LIMIAR_STF = float(os.getenv("NOTICIAS_LIMIAR_STF", "0.25"))


def mesmo_fato(chave: str, palavras: frozenset, anteriores) -> bool:
    """Se a notícia repete um dos alertas `anteriores` (palavras das manchetes)
    que já têm a mesma chave. Pesquisa decide só pela chave, que leva o
    instituto: as manchetes da mesma pesquisa variam demais."""
    if not anteriores:
        return False
    if chave.startswith("pesquisa-executivo|"):
        return True
    limiar = LIMIAR_MESMO_FATO
    if chave == CHAVE_STF:
        limiar = max(limiar, LIMIAR_STF)
        palavras = palavras - _PALAVRAS_STF
        anteriores = [a - _PALAVRAS_STF for a in anteriores]
    return any(len(palavras & a) / max(1, len(palavras | a)) >= limiar
               for a in anteriores)


def _chaves_vistas(chave, titulo) -> set:
    """Alerta de outro tema com o STF na manchete também conta como visto no STF."""
    t = _sem_acento(_titulo_sem_veiculo(titulo)).lower()
    return {chave, CHAVE_STF} if _RE_TITULO_STF.search(t) else {chave}


def carregar_chaves_recentes(aba) -> dict:
    """Alertas das últimas JANELA_DEDUP_HORAS: {chave: [palavras da manchete]}.

    Lê só quatro colunas e só o topo da aba (LIMITE_DEDUP linhas): a inserção é
    sempre no topo, então tudo que é recente está lá.
    """
    headers = aba.row_values(1)
    if "alerta_chave" not in headers or "data" not in headers:
        return {}
    corte = datetime.now(BRT) - timedelta(hours=JANELA_DEDUP_HORAS)
    recentes: dict = {}
    for r in _ler_colunas(aba, headers, ("alerta_chave", "data", "alerta", "titulo"),
                          limite=LIMITE_DEDUP):
        chave = r.get("alerta_chave", "")
        dt = _data_planilha(r.get("data", ""))
        # Só alerta que saiu conta. Com o 'repetido' contando, cada repetição
        # renovava a janela e a chave não expirava: fato-eleitoral de Lula ficou
        # de 31/08 a 24/09 com 403 repetidos e 3 alertas, nunca 48h sem notícia.
        if r.get("alerta", "").lower() != "sim":
            continue
        if chave and dt and dt >= corte:   # sem data legível, fora da janela
            for c in _chaves_vistas(chave, r.get("titulo")):
                recentes.setdefault(c, []).append(_palavras_titulo(r.get("titulo")))
    return recentes


def marcar_repetidos(noticias, chaves_recentes):
    """Rebaixa para 'repetido' o alerta cujo fato já foi alertado.

    Vale contra o que já está na planilha e contra a própria rodada: a mesma
    pesquisa sai em quatro veículos no mesmo dia e as quatro chegam juntas aqui.
    A linha continua na planilha com o tema preenchido, só não vira email.
    """
    vistos = {k: list(v) for k, v in chaves_recentes.items()}
    for n in noticias:
        chave = chave_alerta(n)
        n["alerta_chave"] = chave
        if not chave or n.get("alerta") != "sim":
            continue
        palavras = _palavras_titulo(n.get("titulo"))
        if mesmo_fato(chave, palavras, vistos.get(chave)):
            n["alerta"] = "repetido"
        else:
            vistos.setdefault(chave, []).append(palavras)
    return noticias


COLUNAS_PLANILHA = [
    "candidato", "cargo", "uf", "partido", "status", "convencao", "tipo",
    "alerta", "alerta_tema", "instituto", "abrangencia", "resumo",
    "confianca", "titulo", "fonte", "data", "link", "link_real", "busca",
    "alerta_chave", "alerta_enviado_em", "texto_completo",
]

# A ordem acima só vale pra uma aba criada do zero. Na aba que já existe, coluna
# nova entra no fim do cabeçalho (_garantir_colunas) e a gravação é toda por
# nome, então a posição não muda nada.


def _gc():
    import gspread
    from google.oauth2.service_account import Credentials
    creds_json = os.getenv("GOOGLE_CREDENTIALS_JSON", "")
    if creds_json:
        info = {k: v for k, v in json.loads(creds_json).items() if k in _SA_FIELDS}
    else:
        with open("credentials.json", encoding="utf-8") as f:
            info = {k: v for k, v in json.load(f).items() if k in _SA_FIELDS}
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    return _autorizar(Credentials.from_service_account_info(info, scopes=scopes))


def _sheets_aba(tentativas: int = 3):
    import gspread
    erro = None
    for tentativa in range(1, tentativas + 1):
        try:
            sh = _gc().open_by_key(SHEET_ID)
            try:
                aba = sh.worksheet(SHEET_ABA)
            except gspread.exceptions.WorksheetNotFound:
                print(f"Aba '{SHEET_ABA}' não encontrada — criando com cabeçalho...")
                aba = sh.add_worksheet(title=SHEET_ABA, rows=5000, cols=len(COLUNAS_PLANILHA))
                aba.append_row(COLUNAS_PLANILHA)
                return aba
            _garantir_colunas(aba)
            return aba
        except Exception as e:
            erro = e
            print(f"Tentativa {tentativa}/{tentativas} de abrir a planilha '{SHEET_ABA}' falhou: {e}")
            if tentativa < tentativas:
                time.sleep(3 * tentativa)
    raise RuntimeError(
        f"Não foi possível abrir a planilha '{SHEET_ABA}' após {tentativas} tentativas. Causa: {erro}")


def _garantir_colunas(aba):
    """Acrescenta no fim do cabeçalho as colunas que o código já grava e a
    planilha ainda não tem.

    A gravação é toda por nome de coluna (`headers` da planilha viva), então uma
    coluna nova no código sem coluna na planilha é ignorada em silêncio: o campo
    é classificado, custa Gemini e não chega em lugar nenhum.

    A grade cresce antes da escrita: escrever em coluna fora do tamanho da
    planilha devolve 400 ("exceeds grid limits"), e foi o que derrubou a rodada
    de 30/07 quando a coluna 'tipo' entrou no código — a aba tinha exatamente 15
    colunas ocupadas.
    """
    from gspread.utils import rowcol_to_a1
    headers = aba.row_values(1)
    if not headers:
        return
    faltando = [c for c in COLUNAS_PLANILHA if c not in headers]
    if not faltando:
        return
    inicio = len(headers) + 1
    fim = inicio + len(faltando) - 1
    largura = _col_count_atual(aba)
    if fim > largura:
        aba.add_cols(fim - largura)
    faixa = f"{rowcol_to_a1(1, inicio)}:{rowcol_to_a1(1, fim)}"
    aba.update(range_name=faixa, values=[faltando])
    print(f"Coluna(s) acrescentada(s) no cabeçalho: {', '.join(faltando)}")


# Quantas linhas do topo da aba as varreduras de alerta olham. A inserção é
# sempre no topo (salvar_no_sheets), então alerta pendente de envio e chave
# recente estão sempre nas primeiras linhas. Tem de cobrir com folga a maior
# rodada: com 600, a de 30/11/2026 gravou 1.376 linhas e 65 dos 128 alertas
# ficaram sem email.
LIMITE_VARREDURA = int(os.getenv("NOTICIAS_LIMITE_VARREDURA", "5000"))

# Notícia publicada há mais de DIAS_GUARDADOS sai da aba no fim da rodada. Sem
# isso a planilha chega ao limite de tamanho do Google e para de aceitar
# gravação (03/10 e 29/11/2026). As de transição já estão na planilha de
# transição (transicao_sincroniza.py), que não perde o que sai daqui.
DIAS_GUARDADOS = int(os.getenv("NOTICIAS_DIAS_GUARDADOS", "15"))


def _col_letra(headers, coluna):
    from gspread.utils import rowcol_to_a1
    return rowcol_to_a1(1, headers.index(coluna) + 1).rstrip("1")


def _ler_colunas(aba, headers, colunas, limite=None):
    """batch_get de colunas inteiras pelo nome, do topo até `limite`.

    Devolve [{coluna: valor}] com a linha da planilha em '_linha'. Só as colunas
    pedidas: uma delas é o texto completo do artigo, e get_all_values() na aba
    inteira baixa dezenas de MB por rodada.
    """
    colunas = [c for c in colunas if c in headers]
    if not colunas:
        return []
    fim = limite or LIMITE_VARREDURA
    faixas = [f"{_col_letra(headers, c)}2:{_col_letra(headers, c)}{fim}" for c in colunas]
    blocos = aba.batch_get(faixas)
    total = max((len(b) for b in blocos), default=0)
    registros = []
    for i in range(total):
        reg = {"_linha": i + 2}
        for coluna, bloco in zip(colunas, blocos):
            linha = bloco[i] if i < len(bloco) else []
            reg[coluna] = (linha[0] if linha else "").strip()
        registros.append(reg)
    return registros


def carregar_sites_regionais():
    """Lê a planilha de sites regionais e retorna [(dominio, uf)]."""
    if not SITES_ID:
        print("SPREADSHEET_ID_SITES não definido; pulando sites regionais.")
        return []
    try:
        aba = _gc().open_by_key(SITES_ID).worksheet(SITES_ABA)
        registros = aba.get_all_records()
    except Exception as e:
        print(f"Aviso: não foi possível ler os sites regionais: {e}")
        return []
    sites, vistos = [], set()
    for r in registros:
        link = str(r.get("Link", "") or r.get("link", "")).strip()
        estado = str(r.get("Estado", "") or r.get("estado", "")).strip()
        if not link:
            continue
        alvo = link if "//" in link else "http://" + link
        dom = urllib.parse.urlparse(alvo).netloc.lower()
        dom = dom[4:] if dom.startswith("www.") else dom
        if not dom or dom in vistos:
            continue
        vistos.add(dom)
        sites.append((dom, NOME_UF.get(estado.lower(), "")))
    return sites


def coletar_regionais(sites):
    """Busca no Google Notícias restrito a cada domínio (site:), tagueando a UF."""
    pedidos = [(f"site:{dom} {termos}", dom, uf)
               for dom, uf in sites for termos in BLOCOS]
    origem = {busca: (dom, uf) for busca, dom, uf in pedidos}

    vistos, resultado = set(), []
    for busca, itens in _buscar_em_paralelo([p[0] for p in pedidos]):
        dom, uf = origem[busca]
        for it in itens:
            chave = it['titulo'].strip().lower()
            if chave and chave not in vistos:
                vistos.add(chave)
                it['busca'] = f"regional:{dom}"
                it['uf_regional'] = uf
                resultado.append(it)
    return resultado


def carregar_titulos_existentes(tentativas=3):
    """Retorna o conjunto de títulos já salvos na aba do Sheets.

    Levanta erro em vez de devolver conjunto vazio: sem os títulos, TODA notícia
    coletada vira notícia nova, e a rodada reclassifica a planilha inteira. Em
    30/07 isso aconteceu por um 400 do Sheets engolido aqui — 1369 notícias
    reclassificadas do zero, 3h25 de runner e o dinheiro de Gemini jogados fora
    (a rodada ainda morreu antes de salvar). Falhar rápido é mais barato.
    """
    erro = None
    for tentativa in range(1, tentativas + 1):
        try:
            aba = _sheets_aba()
            headers = aba.row_values(1)
            if "titulo" not in headers:
                raise RuntimeError("a aba não tem a coluna 'titulo'")
            col = headers.index("titulo") + 1
            valores = aba.col_values(col)[1:]
            return {v.strip().lower() for v in valores if v.strip()}
        except Exception as e:
            erro = e
            print(f"Tentativa {tentativa} de ler os títulos existentes falhou: {e}")
            if tentativa < tentativas:
                time.sleep(5 * tentativa)
    raise RuntimeError(
        "Não deu pra ler os títulos já salvos, então não dá pra saber o que é "
        f"notícia nova. Rodada abortada antes de gastar Gemini. Causa: {erro}")


def _safe(v):
    # neutraliza injeção de fórmula em texto que começa com = + - @
    s = str(v or "")
    return ("'" + s) if s[:1] in ("=", "+", "-", "@") else s


LOTE_RECLASSIFICACAO = 25  # linhas por batch_update


def reclassificar_pendentes(aba):
    """Reclassifica no Gemini as linhas com a coluna 'status' vazia (ex.: você
    apagou a classificação à mão pra refazer). Atualiza só as colunas de
    classificação, mantendo a notícia.

    Salva em lotes de LOTE_RECLASSIFICACAO linhas em vez de um único
    batch_update no final: com milhares de linhas pendentes (cada uma custa
    um download de artigo + uma chamada ao Gemini), o job pode ser cancelado
    pelo timeout do runner antes de terminar. Sem salvar incrementalmente,
    isso jogava fora todo o progresso já feito, porque a lista de updates só
    ia pro Sheets no final do loop inteiro.

    Cada lote é classificado em paralelo (mesmo pool da coleta) e só então
    gravado, para o progresso continuar sendo salvo de LOTE em LOTE.
    """
    headers = aba.row_values(1)
    if "titulo" not in headers or "status" not in headers:
        return

    def _letra(coluna):
        return _col_letra(headers, coluna)

    # Só as três colunas que interessam, em vez de get_all_values(): a aba tem
    # mais de 11 mil linhas e uma delas é o texto completo do artigo, ou seja,
    # dezenas de MB baixados a cada rodada só pra achar as linhas sem status.
    lidas = ("titulo", "status", "link")
    faixas = [f"{_letra(c)}2:{_letra(c)}" for c in lidas if c in headers]
    blocos = aba.batch_get(faixas)
    coluna_de = dict(zip([c for c in lidas if c in headers], blocos))

    def _valor(coluna, i):
        bloco = coluna_de.get(coluna) or []
        linha = bloco[i] if i < len(bloco) else []
        return (linha[0] if linha else "").strip()

    # "resumo" fica de fora: não é gerado aqui, é o alerta que alguém gerou e
    # decidiu salvar no painel. Reclassificar não pode sobrescrever isso.
    # "alerta_enviado_em" também fica de fora, por outro motivo: é registro do que
    # já saiu por email, não classificação. Reescrever apagaria o histórico e
    # reenviaria alerta velho.
    cols = [c for c in ("candidato", "cargo", "uf", "partido", "status", "convencao",
                        "tipo", "alerta", "alerta_tema", "instituto", "abrangencia", "alerta_chave",
                        "confianca", "link_real", "texto_completo")
            if c in headers]
    # célula por célula, não um range candidato→confiança: se as colunas novas
    # forem adicionadas fora da ordem (ex.: no fim da planilha, depois de titulo/
    # fonte/data/link/busca), um range contíguo escreveria por cima dessas colunas.
    col_letra = {c: _letra(c) for c in cols}

    total_linhas = max((len(b) for b in blocos), default=0)
    pendentes = [
        {"linha": i + 2, "titulo": _valor("titulo", i), "link": _valor("link", i)}
        for i in range(total_linhas)
        if _valor("titulo", i) and not _valor("status", i)
    ]
    if not pendentes:
        return
    print(f"{len(pendentes)} linhas pendentes de reclassificação.")

    def _reclassificar(p):
        trecho, url_real = _ler_pagina(p["link"], titulo=p["titulo"])
        dados = dict(classificar_com_gemini(p["titulo"], trecho),
                     texto_completo=trecho, link_real=url_real, titulo=p["titulo"])
        # a chave de fato depende de campos que só existem depois de classificar
        dados["alerta_chave"] = chave_alerta(dados)
        p["classificacao"] = dados

    total = 0
    for inicio in range(0, len(pendentes), LOTE_RECLASSIFICACAO):
        lote = pendentes[inicio:inicio + LOTE_RECLASSIFICACAO]
        _em_paralelo(lote, _reclassificar, total_rotulo="reclassificadas",
                     passo=len(lote))
        updates = [{"range": f"{col_letra[c]}{p['linha']}",
                    "values": [[_safe(p["classificacao"].get(c))]]}
                   for p in lote if p.get("classificacao") for c in cols]
        if updates:
            aba.batch_update(updates, value_input_option="USER_ENTERED")
            total += sum(1 for p in lote if p.get("classificacao"))
            print(f"[{inicio + len(lote)}/{len(pendentes)}] ({total} salvas)")
    print(f"{total} linhas reclassificadas.")


def salvar_no_sheets(noticias):
    """Adiciona as notícias novas na aba do Google Sheets."""
    if not noticias:
        print("Nenhuma notícia nova para salvar.")
        return
    aba = _sheets_aba()
    headers = aba.row_values(1)
    if not headers:
        aba.append_row(COLUNAS_PLANILHA)
        headers = COLUNAS_PLANILHA
    # mais recentes primeiro, pra entrarem no topo
    def _chave(n):
        try:
            return datetime.strptime(n.get("data", ""), "%d/%m/%Y %H:%M")
        except Exception:
            return datetime.min
    noticias = sorted(noticias, key=_chave, reverse=True)

    linhas = [[_safe(n.get(col)) for col in headers] for n in noticias]
    # insere no topo (logo abaixo do cabeçalho); USER_ENTERED deixa a URL clicável
    aba.insert_rows(linhas, row=2, value_input_option="USER_ENTERED")
    print(f"{len(noticias)} notícias inseridas no topo do Google Sheets.")


# ─── Email do alerta ──────────────────────────────────────────────────────────
# Faixas de plantão, iguais às do agente do Slack. A rodada cai por volta de
# 06h15, 11h15 e 15h15, então na prática o email da manhã vai pra dupla da manhã,
# o do meio-dia pros quatro e o da tarde pra dupla da tarde.
PLANTAO_MANHA = ("Yas", "Paulo")
PLANTAO_TARDE = ("Emilly", "Maria Eduarda")


def plantao(agora=None):
    h = (agora or datetime.now(BRT)).hour
    if 11 <= h <= 13:            # sobreposição: cai pros quatro
        return PLANTAO_MANHA + PLANTAO_TARDE
    if 13 < h < 19:
        return PLANTAO_TARDE
    return PLANTAO_MANHA         # manhã e também fora do horário comercial


ROTULO_TEMA = {
    "pesquisa-executivo": "Pesquisa de opinião",
    "apoio": "Apoios e alianças",
    "rompimento": "Rompimento de aliança",
    "educação": "Educação",
    "visita-presidencial": "Visita presidencial",
    "articulação-política": "Partidos e articulação política",
    "governo-economia": "Governo e economia",
    "justiça-investigações": "Justiça e investigações",
    "justiça-eleitoral": "Justiça Eleitoral",
    "stf": "STF",
    "transição-federal": "Transição de governo · Gov. Federal",
    "transição-subnacional": "Transição de governo · Subnacional",
}


def _secao_email(a) -> str:
    """Seção do email: o tema, e na transição também o escopo.

    Transição federal e estadual chegam para pessoas diferentes do time, então
    saem em seções separadas, com o mesmo escopo do cabeçalho (_header_alerta):
    com UF é subnacional, sem UF é o governo federal.
    """
    tema = a.get("alerta_tema", "")
    if tema == "transição":
        return "transição-subnacional" if _uf_relevante(a) else "transição-federal"
    return tema

PAINEL_URL = os.getenv("PAINEL_NOTICIAS_URL",
                       "https://painel-eixo.streamlit.app/Notícias")


def _bloco_html(a):
    from compartilhado import email_layout as L
    rotulo = " · ".join(filter(None, [
        a.get("candidato"), a.get("partido") and a.get("uf") and f"{a['partido']}/{a['uf']}" or a.get("uf"),
        a.get("instituto"),
    ]))
    link = a.get("link_real") or a.get("link") or ""
    resumo = str(a.get("resumo") or "").replace("*", "").strip()
    # O resumo guardado é o alerta inteiro, sempre nesta ordem: cabeçalho, data,
    # título, corpo e link. No email entra só o corpo (linha 3 em diante), porque
    # título, fonte e link já estão na moldura do bloco. Cortar a partir da linha
    # 2 fazia o título aparecer duas vezes, colado no começo do texto.
    linhas = [l for l in resumo.split("\n") if l.strip()]
    corpo = " ".join(l for l in linhas[3:] if not l.startswith("Link:"))
    return L.item(a.get("titulo"), href=link, rotulo=rotulo,
                  meta=" · ".join(filter(None, [a.get("fonte"), a.get("data")])),
                  texto=corpo, acao="Abrir a notícia")


def _html_alertas(alertas, agora):
    from compartilhado import email_layout as L
    por_tema = {}
    for a in alertas:
        por_tema.setdefault(_secao_email(a), []).append(a)
    corpo = L.nota("O texto pronto para WhatsApp de cada alerta está no botão de "
                   "envelope do painel interno. Confira a fonte antes de disparar.")
    for tema in ROTULO_TEMA:
        if por_tema.get(tema):
            corpo += L.secao(ROTULO_TEMA.get(tema, tema), len(por_tema[tema]))
            corpo += "".join(_bloco_html(a) for a in por_tema[tema])
    temas = [(len(por_tema[t]), ROTULO_TEMA.get(t, t)) for t in ROTULO_TEMA if por_tema.get(t)]
    return L.pagina(
        "Alerta de notícias", "Alertas de notícias",
        agora.strftime("%d/%m/%Y, %Hh%M"), corpo,
        nums=[(len(alertas), "alertas novos"), (len(temas), "temas")],
        previa=" · ".join(f"{n} {r}" for n, r in temas),
        botoes=[("Abrir o painel interno", PAINEL_URL)],
    )


def reescrever_alertas_sem_texto(aba):
    """Escreve o alerta das linhas marcadas alerta='sim' que estão sem resumo.

    Mesma convenção da reclassificação por status vazio: apagar a célula é o
    jeito de pedir de novo. Serve pra refazer um texto ruim e pra alcançar linha
    que virou alerta na reclassificação, onde a escrita não passa.

    Só linhas recentes, pela data de publicação: alerta antigo sem resumo é
    linha de antes desta rotina existir, e reescrever custaria Gemini à toa.
    """
    headers = aba.row_values(1)
    if "alerta" not in headers or "resumo" not in headers:
        return
    campos = ("alerta", "resumo", "titulo", "fonte", "data", "link", "link_real",
              "candidato", "partido", "uf", "cargo", "instituto", "alerta_tema",
              "texto_completo")
    corte = datetime.now(BRT) - timedelta(days=JANELA_DIAS + 1)
    pendentes = []
    for r in _ler_colunas(aba, headers, campos):
        if r.get("alerta") != "sim" or r.get("resumo"):
            continue
        dt = _data_planilha(r.get("data", ""))
        if dt and dt < corte:
            continue
        pendentes.append(r)
    if not pendentes:
        return
    print(f"{len(pendentes)} alerta(s) sem texto; reescrevendo...")

    def _escrever(r):
        r["resumo_novo"] = gerar_texto_alerta(r)

    _em_paralelo(pendentes, _escrever, total_rotulo="alertas reescritos", passo=5)
    letra = _col_letra(headers, "resumo")
    updates = [{"range": f"{letra}{r['_linha']}", "values": [[_safe(r["resumo_novo"])]]}
               for r in pendentes if r.get("resumo_novo")]
    if updates:
        aba.batch_update(updates, value_input_option="USER_ENTERED")
    print(f"{len(updates)} alerta(s) reescrito(s).")


def _colapsar_por_fato(aba, headers, pendentes):
    """Última passada de deduplicação, imediatamente antes do email.

    A deduplicação da coleta (marcar_repetidos) só alcança notícia nova. Linha
    que virou alerta por outro caminho, como reclassificação ou correção à mão,
    chega aqui sem ter sido conferida: no envio de 10/08 às 16:15 saíram dois
    Tarcísio e dois Bocalom, cada par do mesmo veículo com o nome grafado
    diferente no RSS.

    Confere contra os outros pendentes e contra o que já foi enviado, e devolve
    (o que envia, o que rebaixa).
    """
    if "alerta_chave" not in headers:
        return pendentes, []
    # Mesma régua da coleta (mesmo_fato): enviado nas últimas JANELA_DEDUP_HORAS,
    # mesma chave e manchete parecida. Antes bastava a chave já ter saído alguma
    # vez no topo da aba.
    corte = datetime.now(BRT) - timedelta(hours=JANELA_DEDUP_HORAS)
    vistos: dict = {}
    for r in _ler_colunas(aba, headers, ("alerta_chave", "alerta_enviado_em", "titulo"),
                          limite=LIMITE_DEDUP):
        enviado = _data_planilha(r.get("alerta_enviado_em", ""))
        if r.get("alerta_chave") and enviado and enviado >= corte:
            for c in _chaves_vistas(r["alerta_chave"], r.get("titulo")):
                vistos.setdefault(c, []).append(_palavras_titulo(r.get("titulo")))
    envia, rebaixa = [], []
    for r in pendentes:
        chave = r.get("alerta_chave", "")
        palavras = _palavras_titulo(r.get("titulo"))
        if chave and mesmo_fato(chave, palavras, vistos.get(chave)):
            rebaixa.append(r)
            continue
        if chave:
            vistos.setdefault(chave, []).append(palavras)
        envia.append(r)
    return envia, rebaixa


def enviar_alertas_pendentes(aba):
    """Manda por email os alertas ainda não enviados e carimba a hora do envio.

    O carimbo (coluna alerta_enviado_em) só é gravado depois que o envio dá
    certo, então email que falhou volta na rodada seguinte em vez de sumir. É
    esse carimbo, e não a rodada em que a notícia entrou, que define o que já foi
    avisado.

    Filtra pela data de publicação além do carimbo: sem isso, uma linha antiga
    reclassificada à mão viraria email de notícia de semanas atrás.
    """
    headers = aba.row_values(1)
    if "alerta" not in headers or "alerta_enviado_em" not in headers:
        print("Aba sem as colunas de alerta; pulando envio.")
        return
    # alerta_chave faltava aqui até 24/09, e sem ela _colapsar_por_fato não
    # rebaixava nada: toda chave chegava vazia.
    campos = ("alerta", "alerta_enviado_em", "alerta_tema", "titulo", "fonte", "data",
              "link", "link_real", "candidato", "partido", "uf", "instituto", "resumo",
              "alerta_chave")
    corte = datetime.now(BRT) - timedelta(days=JANELA_DIAS + 1)
    pendentes = []
    for r in _ler_colunas(aba, headers, campos):
        if r.get("alerta") != "sim" or r.get("alerta_enviado_em"):
            continue
        dt = _data_planilha(r.get("data", ""))
        if dt and dt < corte:
            continue
        pendentes.append(r)
    if not pendentes:
        print("Nenhum alerta novo para enviar.")
        return

    pendentes, repetidos = _colapsar_por_fato(aba, headers, pendentes)
    if repetidos:
        # rebaixar já basta pra não voltarem: a varredura acima só olha alerta='sim'
        letra_al = _col_letra(headers, "alerta")
        aba.batch_update([{"range": f"{letra_al}{r['_linha']}", "values": [["repetido"]]}
                          for r in repetidos], value_input_option="USER_ENTERED")
        print(f"{len(repetidos)} alerta(s) rebaixado(s) por repetir fato já alertado.")
    if not pendentes:
        print("Todos os pendentes eram repetição; nada a enviar.")
        return

    agora = datetime.now(BRT)
    dests = destinatarios("DESTINATARIOS_NOTICIAS")
    assunto = f"Alertas eleições 2026 · {agora.strftime('%d/%m %H:%M')} · {len(pendentes)} novo(s)"
    print(f"{len(pendentes)} alerta(s) pendente(s); enviando para {len(dests)} destinatário(s)...")
    if not enviar_email(assunto, _html_alertas(pendentes, agora), dests):
        print("Email não saiu; os alertas ficam pendentes para a próxima rodada.")
        return

    carimbo = agora.strftime("%d/%m/%Y %H:%M")
    letra = _col_letra(headers, "alerta_enviado_em")
    aba.batch_update([{"range": f"{letra}{r['_linha']}", "values": [[carimbo]]}
                      for r in pendentes], value_input_option="USER_ENTERED")
    print(f"{len(pendentes)} alerta(s) marcado(s) como enviado(s).")


def faixas_antigas(datas, corte):
    """Faixas (primeira, última) de linhas da planilha com data anterior a
    `corte`, de baixo para cima. `datas` começa na linha 2; data ilegível ou
    vazia nunca entra."""
    faixas = []
    for linha, valor in enumerate(datas, start=2):
        dt = _data_planilha(valor)
        if not dt or dt >= corte:
            continue
        if faixas and faixas[-1][1] == linha - 1:
            faixas[-1][1] = linha
        else:
            faixas.append([linha, linha])
    return [tuple(f) for f in reversed(faixas)]


def limpar_antigas(aba, agora=None):
    """Apaga da aba as notícias com mais de DIAS_GUARDADOS dias.

    Freio: se mais da metade da aba fosse embora de uma vez, não apaga nada e
    avisa no run. Isso só acontece com data corrompida ou depois de muitos dias
    sem rodada, e nos dois casos alguém precisa olhar antes.
    """
    headers = aba.row_values(1)
    if "data" not in headers:
        return 0
    datas = aba.col_values(headers.index("data") + 1)[1:]
    corte = ((agora or datetime.now(BRT)).replace(hour=0, minute=0, second=0, microsecond=0)
             - timedelta(days=DIAS_GUARDADOS))
    faixas = faixas_antigas(datas, corte)
    total = sum(fim - ini + 1 for ini, fim in faixas)
    if not total:
        print(f"Nenhuma notícia com mais de {DIAS_GUARDADOS} dias para apagar.")
        return 0
    if total > len(datas) / 2:
        print(f"::warning::limpeza não feita: {total} de {len(datas)} linhas têm mais de "
              f"{DIAS_GUARDADOS} dias; conferir a coluna data da aba {SHEET_ABA}")
        return 0
    # de baixo para cima, para uma exclusão não mudar o número das linhas da outra
    aba.spreadsheet.batch_update({"requests": [
        {"deleteDimension": {"range": {"sheetId": aba.id, "dimension": "ROWS",
                                       "startIndex": ini - 1, "endIndex": fim}}}
        for ini, fim in faixas]})
    print(f"{total} notícias com mais de {DIAS_GUARDADOS} dias apagadas (antes de {corte:%d/%m/%Y}).")
    return total


if __name__ == '__main__':
    print("Carregando títulos já salvos na planilha...")
    titulos_existentes = carregar_titulos_existentes()
    print(f"{len(titulos_existentes)} títulos já na planilha.")

    noticias = coletar()   # presidente + governador + senador (palavra-chave)

    sites = carregar_sites_regionais()
    if sites:
        print(f"{len(sites)} sites regionais; buscando via site:...")
        noticias += coletar_regionais(sites)

    # dedup por título entre as duas fontes (nacional + regional)
    vistos, unicas = set(), []
    for n in noticias:
        chave = n["titulo"].strip().lower()
        if chave and chave not in vistos:
            vistos.add(chave)
            unicas.append(n)
    noticias = unicas

    novas = [n for n in noticias if n["titulo"].strip().lower() not in titulos_existentes]
    print(f"{len(novas)} notícias novas (de {len(noticias)} coletadas)")

    if novas:
        novas = classificar_noticias(novas)
        marcar_repetidos(novas, carregar_chaves_recentes(_sheets_aba()))
        escrever_alertas(novas)
        salvar_no_sheets(novas)

    # reclassifica linhas cuja classificação foi apagada à mão (status vazio)
    reclassificar_pendentes(_sheets_aba())

    # depois de gravar, nunca antes: alerta que não chegou na planilha não pode
    # sair por email, senão ninguém acha a linha pra trabalhar em cima dela
    try:
        aba = _sheets_aba()
        reescrever_alertas_sem_texto(aba)   # inclusive o que virou alerta na reclassificação
        enviar_alertas_pendentes(aba)
    except Exception as e:
        # a raspagem é o produto principal; email é o aviso. Falha aqui não
        # derruba a rodada, e o que não saiu volta na próxima (sem carimbo).
        print(f"Falha ao enviar os alertas por email: {e}")

    # por último, com tudo já gravado e avisado
    try:
        limpar_antigas(_sheets_aba())
    except Exception as e:
        print(f"::warning::a limpeza das notícias antigas falhou: {e}")

    _resumo_uso_tokens("notícias", USO_TOKENS)
