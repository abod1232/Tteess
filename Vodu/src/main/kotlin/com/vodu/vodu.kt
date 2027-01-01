package com.vodu

import android.os.Build
import android.widget.Toast
import com.fasterxml.jackson.annotation.JsonProperty
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.CommonActivity.showToast
import com.lagradost.cloudstream3.LoadResponse.Companion.addActors
import com.lagradost.cloudstream3.LoadResponse.Companion.addTrailer
import com.lagradost.cloudstream3.utils.AppUtils.tryParseJson
import com.lagradost.cloudstream3.utils.ExtractorLink
import com.lagradost.cloudstream3.utils.Qualities
import com.lagradost.cloudstream3.utils.getQualityFromName
import com.lagradost.cloudstream3.utils.newExtractorLink
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import org.jsoup.Jsoup
import org.jsoup.nodes.Document
import org.jsoup.nodes.Element
import java.io.BufferedReader
import java.io.IOException
import java.io.InputStreamReader
import java.io.OutputStream
import java.net.*
import java.security.SecureRandom
import java.security.cert.X509Certificate
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.*

object SniProxyManager {
    var fakeSni: String = "help.twitter.com"
    var refererUrl: String = "https://movie.vodu.me/"
    const val USER_AGENT =
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

    private var serverSocket: ServerSocket? = null
    private var localPort: Int = -1
    private val executor = Executors.newCachedThreadPool()

    private val urlMap = ConcurrentHashMap<String, String>()
    private val reverseMap = ConcurrentHashMap<String, String>()
    private val idCounter = AtomicLong(1)

    val client: OkHttpClient by lazy {
        val trustAllCerts = arrayOf<TrustManager>(object : X509TrustManager {
            override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) {}
            override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) {}
            override fun getAcceptedIssuers(): Array<X509Certificate> = arrayOf()
        })

        val sslContext = SSLContext.getInstance("TLS").apply {
            init(null, trustAllCerts, SecureRandom())
        }

        val sniSocketFactory = SniSSLSocketFactory(sslContext.socketFactory) { fakeSni }

        OkHttpClient.Builder()
            .protocols(listOf(Protocol.HTTP_1_1))
            .sslSocketFactory(sniSocketFactory, trustAllCerts[0] as X509TrustManager)
            .hostnameVerifier { _, _ -> true }
            .connectTimeout(20, TimeUnit.SECONDS)
            .readTimeout(60, TimeUnit.SECONDS)
            .followRedirects(true)
            .followSslRedirects(true)
            .build()
    }

    @Synchronized
    fun ensureStarted(): Int {
        if (serverSocket != null && !serverSocket!!.isClosed && localPort > 0) {
            return localPort
        }
        val socket = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        serverSocket = socket
        localPort = socket.localPort

        Thread({
            while (!socket.isClosed) {
                try {
                    val clientSock = socket.accept()
                    executor.execute { handleProxyClient(clientSock) }
                } catch (_: Exception) {
                    if (socket.isClosed) break
                }
            }
        }, "VoduLocalProxy").apply {
            isDaemon = true
            start()
        }
        return localPort
    }

    fun wrapUrl(originalUrl: String?, extHint: String = ""): String? {
        if (originalUrl.isNullOrBlank()) return null
        if (originalUrl.startsWith("http://127.0.0.1") ||
            originalUrl.contains("youtube.com", true) ||
            originalUrl.contains("youtu.be", true)
        ) {
            return originalUrl
        }
        val port = ensureStarted()
        val key = "$originalUrl|$extHint"
        val path = reverseMap.getOrPut(key) {
            val id = idCounter.getAndIncrement()
            val cleanExt = when {
                extHint.startsWith(".") -> extHint
                extHint.isNotBlank() -> ".$extHint"
                else -> ""
            }
            val p = "/f/$id$cleanExt"
            urlMap[p] = originalUrl
            p
        }
        return "http://127.0.0.1:$port$path"
    }

    private fun handleProxyClient(clientSock: Socket) {
        clientSock.use { sock ->
            try {
                sock.soTimeout = 30_000
                val reader = BufferedReader(InputStreamReader(sock.getInputStream()))
                val requestLine = reader.readLine() ?: return
                val parts = requestLine.split(" ")
                if (parts.size < 2) return

                val method = parts[0].uppercase()
                val rawPath = parts[1]

                val reqHeaders = mutableMapOf<String, String>()
                while (true) {
                    val line = reader.readLine() ?: break
                    if (line.isEmpty()) break
                    val idx = line.indexOf(':')
                    if (idx > 0) {
                        val key = line.substring(0, idx).trim().lowercase()
                        val value = line.substring(idx + 1).trim()
                        reqHeaders[key] = value
                    }
                }

                val targetUrl = extractUrlParam(rawPath) ?: run {
                    sendSimpleError(sock.getOutputStream(), 404, "Not found")
                    return
                }

                val upstreamReqBuilder = Request.Builder()
                    .url(targetUrl)
                    .header("User-Agent", USER_AGENT)
                    .header("Accept", "*/*")
                    .header("Accept-Encoding", "identity")
                    .header("Referer", refererUrl)

                reqHeaders["range"]?.let { upstreamReqBuilder.header("Range", it) }

                if (method == "HEAD") upstreamReqBuilder.head() else upstreamReqBuilder.get()

                client.newCall(upstreamReqBuilder.build()).execute().use { upstreamResp ->
                    val out = sock.getOutputStream()
                    val isM3u8 = targetUrl.contains(".m3u8", true) ||
                        rawPath.substringBefore('?').endsWith(".m3u8", true) ||
                        (upstreamResp.header("Content-Type")?.contains("mpegurl", true) == true)

                    if (method != "HEAD" && isM3u8 && upstreamResp.isSuccessful) {
                        val rawPlaylist = upstreamResp.body?.string().orEmpty()
                        val rewritten = rewriteM3u8(rawPlaylist, upstreamResp.request.url.toString())
                        val bytes = rewritten.toByteArray(Charsets.UTF_8)

                        val headerText = buildString {
                            append("HTTP/1.1 200 OK\r\n")
                            append("Content-Type: application/vnd.apple.mpegurl\r\n")
                            append("Content-Length: ${bytes.size}\r\n")
                            append("Connection: close\r\n\r\n")
                        }
                        out.write(headerText.toByteArray(Charsets.US_ASCII))
                        out.write(bytes)
                        out.flush()
                        return
                    }

                    writeResponseHeaders(out, upstreamResp, rawPath)
                    if (method != "HEAD") {
                        upstreamResp.body?.byteStream()?.use { input ->
                            val buffer = ByteArray(256 * 1024)
                            while (true) {
                                val read = input.read(buffer)
                                if (read == -1) break
                                out.write(buffer, 0, read)
                            }
                            out.flush()
                        }
                    }
                }
            } catch (_: IOException) {
            } catch (_: Exception) {
            }
        }
    }

    private fun writeResponseHeaders(out: OutputStream, resp: Response, rawPath: String) {
        val statusMsg = resp.message.ifBlank {
            if (resp.code == 206) "Partial Content" else "OK"
        }
        val sb = StringBuilder()
        sb.append("HTTP/1.1 ${resp.code} $statusMsg\r\n")

        val cleanPath = rawPath.substringBefore('?').lowercase()
        val contentType = when {
            cleanPath.endsWith(".vtt") -> "text/vtt; charset=utf-8"
            cleanPath.endsWith(".srt") -> "application/x-subrip; charset=utf-8"
            cleanPath.endsWith(".ass") || cleanPath.endsWith(".ssa") -> "text/x-ssa; charset=utf-8"
            else -> resp.header("Content-Type")
        }
        contentType?.let { sb.append("Content-Type: $it\r\n") }

        listOf("Content-Length", "Content-Range", "Accept-Ranges").forEach { name ->
            resp.header(name)?.let { value ->
                sb.append("$name: $value\r\n")
            }
        }
        sb.append("Connection: close\r\n\r\n")
        out.write(sb.toString().toByteArray(Charsets.US_ASCII))
    }

    private fun rewriteM3u8(playlist: String, baseUrl: String): String {
        val baseUri = try { URI(baseUrl) } catch (_: Exception) { null }
        return playlist.lines().joinToString("\n") { line ->
            val trimmed = line.trim()
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                line
            } else {
                val resolved = try {
                    baseUri?.resolve(trimmed)?.toString() ?: trimmed
                } catch (_: Exception) {
                    trimmed
                }
                val ext = if (resolved.contains(".m3u8", true)) ".m3u8" else ".ts"
                wrapUrl(resolved, ext) ?: resolved
            }
        }
    }

    private fun extractUrlParam(rawPath: String): String? {
        val cleanPath = rawPath.substringBefore('?')
        return urlMap[cleanPath]
    }

    private fun sendSimpleError(out: OutputStream, code: Int, msg: String) {
        val body = msg.toByteArray()
        val header = "HTTP/1.1 $code Error\r\nContent-Length: ${body.size}\r\nConnection: close\r\n\r\n"
        out.write(header.toByteArray(Charsets.US_ASCII))
        out.write(body)
        out.flush()
    }
}

private class SniSSLSocketFactory(
    private val delegate: SSLSocketFactory,
    private val sniProvider: () -> String
) : SSLSocketFactory() {

    override fun getDefaultCipherSuites(): Array<String> = delegate.defaultCipherSuites
    override fun getSupportedCipherSuites(): Array<String> = delegate.supportedCipherSuites

    override fun createSocket(): Socket = wrap(delegate.createSocket())
    override fun createSocket(s: Socket, host: String, port: Int, autoClose: Boolean): Socket =
        wrap(delegate.createSocket(s, host, port, autoClose))

    override fun createSocket(host: String, port: Int): Socket =
        wrap(delegate.createSocket(host, port))

    override fun createSocket(host: String, port: Int, localHost: InetAddress, localPort: Int): Socket =
        wrap(delegate.createSocket(host, port, localHost, localPort))

    override fun createSocket(host: InetAddress, port: Int): Socket =
        wrap(delegate.createSocket(host, port))

    override fun createSocket(address: InetAddress, port: Int, localAddress: InetAddress, localPort: Int): Socket =
        wrap(delegate.createSocket(address, port, localAddress, localPort))

    private fun wrap(socket: Socket): Socket {
        return if (socket is SSLSocket) CustomSniSSLSocket(socket, sniProvider()) else socket
    }
}

private class CustomSniSSLSocket(
    private val inner: SSLSocket,
    private val sni: String
) : SSLSocket() {

    init {
        applySniNow()
    }

    private fun applySniNow() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
            val params = inner.sslParameters
            params.serverNames = listOf(SNIHostName(sni))
            inner.sslParameters = params
        }
        try {
            inner.javaClass.getMethod("setHostname", String::class.java).invoke(inner, sni)
        } catch (_: Exception) {
        }
    }

    override fun startHandshake() {
        applySniNow()
        inner.startHandshake()
    }

    override fun setSSLParameters(params: SSLParameters?) {
        if (params != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
            params.serverNames = listOf(SNIHostName(sni))
        }
        inner.sslParameters = params
    }

    override fun getSSLParameters(): SSLParameters = inner.sslParameters
    override fun getSupportedCipherSuites(): Array<String> = inner.supportedCipherSuites
    override fun getEnabledCipherSuites(): Array<String> = inner.enabledCipherSuites
    override fun setEnabledCipherSuites(suites: Array<out String>?) { inner.enabledCipherSuites = suites }
    override fun getSupportedProtocols(): Array<String> = inner.supportedProtocols
    override fun getEnabledProtocols(): Array<String> = inner.enabledProtocols
    override fun setEnabledProtocols(protocols: Array<out String>?) { inner.enabledProtocols = protocols }
    override fun getSession(): SSLSession = inner.session
    override fun addHandshakeCompletedListener(listener: HandshakeCompletedListener?) =
        inner.addHandshakeCompletedListener(listener)
    override fun removeHandshakeCompletedListener(listener: HandshakeCompletedListener?) =
        inner.removeHandshakeCompletedListener(listener)
    override fun setUseClientMode(mode: Boolean) { inner.useClientMode = mode }
    override fun getUseClientMode(): Boolean = inner.useClientMode
    override fun setNeedClientAuth(need: Boolean) { inner.needClientAuth = need }
    override fun getNeedClientAuth(): Boolean = inner.needClientAuth
    override fun setWantClientAuth(want: Boolean) { inner.wantClientAuth = want }
    override fun getWantClientAuth(): Boolean = inner.wantClientAuth
    override fun setEnableSessionCreation(flag: Boolean) { inner.enableSessionCreation = flag }
    override fun getEnableSessionCreation(): Boolean = inner.enableSessionCreation

    override fun connect(endpoint: SocketAddress?) = inner.connect(endpoint)
    override fun connect(endpoint: SocketAddress?, timeout: Int) = inner.connect(endpoint, timeout)
    override fun bind(bindpoint: SocketAddress?) = inner.bind(bindpoint)
    override fun getInetAddress(): InetAddress = inner.inetAddress
    override fun getLocalAddress(): InetAddress = inner.localAddress
    override fun getPort(): Int = inner.port
    override fun getLocalPort(): Int = inner.localPort
    override fun getRemoteSocketAddress(): SocketAddress = inner.remoteSocketAddress
    override fun getLocalSocketAddress(): SocketAddress = inner.localSocketAddress
    override fun getInputStream() = inner.inputStream
    override fun getOutputStream() = inner.outputStream
    override fun setTcpNoDelay(on: Boolean) { inner.tcpNoDelay = on }
    override fun getTcpNoDelay(): Boolean = inner.tcpNoDelay
    override fun setSoLinger(on: Boolean, linger: Int) = inner.setSoLinger(on, linger)
    override fun getSoLinger(): Int = inner.soLinger
    override fun sendUrgentData(data: Int) = inner.sendUrgentData(data)
    override fun setOOBInline(on: Boolean) { inner.oobInline = on }
    override fun getOOBInline(): Boolean = inner.oobInline
    override fun setSoTimeout(timeout: Int) { inner.soTimeout = timeout }
    override fun getSoTimeout(): Int = inner.soTimeout
    override fun setSendBufferSize(size: Int) { inner.sendBufferSize = size }
    override fun getSendBufferSize(): Int = inner.sendBufferSize
    override fun setReceiveBufferSize(size: Int) { inner.receiveBufferSize = size }
    override fun getReceiveBufferSize(): Int = inner.receiveBufferSize
    override fun setKeepAlive(on: Boolean) { inner.keepAlive = on }
    override fun getKeepAlive(): Boolean = inner.keepAlive
    override fun setTrafficClass(tc: Int) { inner.trafficClass = tc }
    override fun getTrafficClass(): Int = inner.trafficClass
    override fun setReuseAddress(on: Boolean) { inner.reuseAddress = on }
    override fun getReuseAddress(): Boolean = inner.reuseAddress
    override fun close() = inner.close()
    override fun shutdownInput() = inner.shutdownInput()
    override fun shutdownOutput() = inner.shutdownOutput()
    override fun isConnected(): Boolean = inner.isConnected
    override fun isBound(): Boolean = inner.isBound
    override fun isClosed(): Boolean = inner.isClosed
    override fun isInputShutdown(): Boolean = inner.isInputShutdown
    override fun isOutputShutdown(): Boolean = inner.isOutputShutdown
}

class VoduProvider : MainAPI() {
    override var mainUrl = "https://movie.vodu.me"
    override var name = "Vodu"
    override val hasMainPage = true
    override var lang = "ar"
    override val hasQuickSearch = false
    override val supportedTypes = setOf(
        TvType.Movie,
        TvType.TvSeries,
        TvType.Anime
    )

    private var lastToastTime = 0L

    override val mainPage = mainPageOf(
        mainUrl to "Featured",
        "$mainUrl/movies" to "Latest Movies",
        "$mainUrl/series" to "Latest Series",
        "$mainUrl/category/15" to "Turkish Series",
        "$mainUrl/category/5" to "Asian Drama",
        "$mainUrl/category/2" to "Anime Series",
        "$mainUrl/category/9" to "Anime Movies",
        "$mainUrl/category/4" to "Arabic Series",
        "$mainUrl/category/7" to "Arabic Movies"
    )

    private suspend fun getSniDocument(url: String, timeoutSec: Long = 15): Document =
        withContext(Dispatchers.IO) {
            SniProxyManager.refererUrl = "$mainUrl/"
            val client = if (timeoutSec == 15L) {
                SniProxyManager.client
            } else {
                SniProxyManager.client.newBuilder()
                    .connectTimeout(timeoutSec, TimeUnit.SECONDS)
                    .readTimeout(timeoutSec, TimeUnit.SECONDS)
                    .build()
            }
            val req = Request.Builder()
                .url(url)
                .header("Referer", "$mainUrl/")
                .header("User-Agent", SniProxyManager.USER_AGENT)
                .build()
            client.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) throw IOException("HTTP ${resp.code}")
                val html = resp.body?.string().orEmpty()
                Jsoup.parse(html, url)
            }
        }

    private suspend fun checkHeadOk(url: String): Boolean = withContext(Dispatchers.IO) {
        try {
            val shortClient = SniProxyManager.client.newBuilder()
                .connectTimeout(3, TimeUnit.SECONDS)
                .readTimeout(3, TimeUnit.SECONDS)
                .build()
            val req = Request.Builder()
                .url(url)
                .head()
                .header("Referer", "$mainUrl/")
                .header("User-Agent", SniProxyManager.USER_AGENT)
                .build()
            shortClient.newCall(req).execute().use { it.isSuccessful }
        } catch (_: Exception) {
            false
        }
    }

    private fun fixImageUrl(url: String?): String? {
        val cleaned = fixUrlNull(url?.replace("&amp;", "&")?.trim()) ?: return null
        return SniProxyManager.wrapUrl(cleaned, ".jpg")
    }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val targetUrl = if (page > 1 && request.data != mainUrl) {
            val sep = if (request.data.contains("?")) "&" else "?"
            "${request.data}${sep}p=$page"
        } else {
            request.data
        }

        val document = try {
            getSniDocument(targetUrl, timeoutSec = 15)
        } catch (e: Exception) {
            if (e is IOException || e is UnknownHostException || e is SSLException) {
                val now = System.currentTimeMillis()
                if (now - lastToastTime > 10_000L) {
                    lastToastTime = now
                    showToast(
                        "يبدو ان شبكتك لا تدعم فودو تاكد من انك تفتحه في العراق 🇮🇶 وعلى شبكة مدعومة",
                        Toast.LENGTH_LONG
                    )
                }
                throw ErrorLoadingException("تعذر الاتصال بـ Vodu، تأكد من الشبكة وحاول مجدداً")
            }
            throw e
        }

        val homeItems = ArrayList<HomePageList>()
        val sections = document.select("div:has(h2.tv-row-title)")

        if (sections.isNotEmpty()) {
            for (section in sections) {
                val title = section.selectFirst("h2.tv-row-title")?.text()?.trim() ?: continue
                val items = section.select("a[href*='/item/']").mapNotNull { it.toSearchResponse() }
                if (items.isNotEmpty()) {
                    homeItems.add(HomePageList(title, items))
                }
            }
        } else {
            val items = document.select("div.grid a[href*='/item/']").mapNotNull { it.toSearchResponse() }
            if (items.isNotEmpty()) {
                homeItems.add(HomePageList(request.name, items))
            }
        }

        val hasNext = request.data != mainUrl && (
            document.select("a[rel=next], a:contains(›)").isNotEmpty() ||
                document.select("ul.flex a[href*='p=${page + 1}']").isNotEmpty()
        )

        return newHomePageResponse(homeItems, hasNext)
    }

    private fun Element.toSearchResponse(): SearchResponse? {
        val link = fixUrlNull(this.attr("href")) ?: return null
        val title = this.selectFirst("p.truncate")?.text()?.trim() ?: return null
        val poster = fixImageUrl(this.selectFirst("img")?.attr("src"))
        val chipText = this.selectFirst("span.ui-chip")?.text()?.lowercase() ?: ""
        val type = if (chipText.contains("series") || chipText.contains("مسلسل")) {
            TvType.TvSeries
        } else {
            TvType.Movie
        }

        return if (type == TvType.Movie) {
            newMovieSearchResponse(title, link, type) {
                this.posterUrl = poster
            }
        } else {
            newTvSeriesSearchResponse(title, link, type) {
                this.posterUrl = poster
            }
        }
    }

    override suspend fun search(query: String): List<SearchResponse>? {
        return search(query, 1)?.items
    }

    override suspend fun search(query: String, page: Int): SearchResponseList? {
        val encoded = URLEncoder.encode(query, "utf-8")
        val searchUrl = "$mainUrl/search?q=$encoded&sort=newest&sortBy=adddate&sortType=desc&p=$page"
        val document = getSniDocument(searchUrl)

        val rawElements = document.select("div.grid a[href*='/item/']")
        if (rawElements.isEmpty()) return null

        val parsedList = rawElements.mapNotNull { it.toSearchResponse() }

        fun getMatchScore(title: String?, qLower: String): Int {
            if (title.isNullOrBlank()) return 0
            val tLower = title.lowercase().trim()
            if (tLower == qLower) return 100
            if (tLower.startsWith(qLower)) return 80
            if (tLower.contains(qLower)) return 60
            val tokens = qLower.split(Regex("\\s+")).filter { it.isNotBlank() }
            val tokenMatches = tokens.count { tLower.contains(it) }
            return if (tokenMatches > 0) 40 + tokenMatches else 0
        }

        val ql = query.lowercase().trim()
        val sortedResults = parsedList
            .mapIndexed { index, item -> Triple(item, getMatchScore(item.name, ql), index) }
            .sortedWith(
                compareByDescending<Triple<SearchResponse, Int, Int>> { it.second }
                    .thenBy { it.third }
            )
            .map { it.first }
            .distinctBy { it.url }

        val hasNextPage = document.select("a[rel=next], a:contains(›)").isNotEmpty() ||
            document.select("ul.flex a[href*='p=${page + 1}']").isNotEmpty()

        return newSearchResponseList(sortedResults, hasNextPage)
    }

    override suspend fun load(url: String): LoadResponse {
        val document = getSniDocument(url)
        val title = document.selectFirst("h1")?.text()?.trim() ?: "Unknown"

        val rawPoster = fixUrlNull(
            document.selectFirst("div.aspect-\\[2\\/3\\] img, div.w-32 img")
                ?.attr("src")?.replace("&amp;", "&")?.trim()
        )
        val poster = SniProxyManager.wrapUrl(rawPoster, ".jpg")

        val rawBackdrop = fixUrlNull(
            document.selectFirst("div.relative.h-\\[45vh\\] img, div.tv-hero img")
                ?.attr("src")?.replace("&amp;", "&")?.trim()
        )
        val backdrop = if (!rawBackdrop.isNullOrBlank() && checkHeadOk(rawBackdrop)) {
            SniProxyManager.wrapUrl(rawBackdrop, ".jpg")
        } else {
            poster
        }

        val plot = document.selectFirst("p.max-w-2xl")?.text()?.trim()
        val ratingText = document.selectFirst("span.text-white.font-bold:has(i.fa-star)")?.text()?.trim()
        val score = ratingText?.replace(Regex("[^0-9.]"), "")?.toDoubleOrNull()?.let {
            Score.from10(it)
        }

        val yearText = document.select("div.flex.items-center span").firstOrNull {
            it.text().matches(Regex(".*\\b(19|20)\\d{2}\\b.*"))
        }?.text()
        val year = yearText?.let { Regex("\\b(19|20)\\d{2}\\b").find(it)?.value?.toIntOrNull() }

        val duration = document.select("div.flex.items-center span").firstOrNull {
            it.text().contains("min")
        }?.text()?.replace(Regex("[^0-9]"), "")?.toIntOrNull()

        val genres = document.selectFirst("p:contains(Genres:)")?.text()
            ?.replace("Genres:", "")
            ?.split(",")
            ?.map { it.trim() }
            ?.filter { it.isNotBlank() }

        val actors = document.select("div:has(> h3:contains(Cast)) a[href*='/actor/']").mapNotNull {
            val actorName = it.selectFirst("p")?.text()?.trim() ?: return@mapNotNull null
            val actorImg = fixImageUrl(it.selectFirst("img")?.attr("src"))
            Actor(actorName, actorImg)
        }

        val recommendations = document.select("div:has(> h3:contains(More Like This)) a[href*='/item/']")
            .mapNotNull { it.toSearchResponse() }

        val trailerId = Regex("""const\s+trailerId\s*=\s*['"]([^'"]+)['"]""")
            .find(document.html())?.groupValues?.get(1)
        val trailerUrl = if (!trailerId.isNullOrBlank()) "https://www.youtube.com/watch?v=$trailerId" else null

        val isSeries = document.select("#seasonTabs, div[id^='seasonPanel_']").isNotEmpty() ||
            document.select("span.ui-chip").any { it.text().contains("Series", true) }

        if (isSeries) {
            val episodes = ArrayList<Episode>()
            val seasonTabs = document.select("#seasonTabs button, #seasonTabs a")
            val seasonPanels = document.select("div[id^='seasonPanel_']")

            seasonPanels.forEachIndexed { index, panel ->
                val tabText = seasonTabs.getOrNull(index)?.text().orEmpty()
                val seasonNum = Regex("""(?:Season|الموسم)\s*(\d+)""", RegexOption.IGNORE_CASE)
                    .find(tabText)?.groupValues?.get(1)?.toIntOrNull()
                    ?: (index + 1)

                val epElements = panel.select("a[href*='/play/episode/']")

                epElements.forEachIndexed { epIndex, epElement ->
                    val epUrl = fixUrlNull(epElement.attr("href")) ?: return@forEachIndexed
                    val epTitle = epElement.selectFirst("p.font-semibold")?.text()?.trim()
                        ?: "Episode ${epIndex + 1}"
                    val epDesc = epElement.selectFirst("p.text-slate-400")?.text()?.trim()
                    val epNum = Regex("""(?:Episode|Ep\.?|الحلقة)\s*(\d+)""", RegexOption.IGNORE_CASE)
                        .find(epTitle)?.groupValues?.get(1)?.toIntOrNull()
                        ?: (epIndex + 1)

                    episodes.add(
                        newEpisode(epUrl) {
                            this.name = epTitle
                            this.season = seasonNum
                            this.episode = epNum
                            this.description = epDesc
                            this.posterUrl = poster
                        }
                    )
                }
            }

            episodes.sortWith(compareBy({ it.season }, { it.episode }))

            return newTvSeriesLoadResponse(title, url, TvType.TvSeries, episodes) {
                this.posterUrl = poster
                this.backgroundPosterUrl = backdrop
                this.plot = plot
                this.year = year
                this.score = score
                this.tags = genres
                this.recommendations = recommendations
                addActors(actors)
                trailerUrl?.let { addTrailer(it) }
            }
        } else {
            val playUrl = fixUrlNull(document.selectFirst("a[href*='/play/']")?.attr("href"))
                ?: url.replace("/item/", "/play/")

            return newMovieLoadResponse(title, url, TvType.Movie, playUrl) {
                this.posterUrl = poster
                this.backgroundPosterUrl = backdrop
                this.plot = plot
                this.year = year
                this.duration = duration
                this.score = score
                this.tags = genres
                this.recommendations = recommendations
                addActors(actors)
                trailerUrl?.let { addTrailer(it) }
            }
        }
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val document = getSniDocument(data)
        val html = document.html()
        var foundLinks = false
        val addedVideos = HashSet<String>()
        val addedSubs = HashSet<String>()

        fun prepareVideoUrl(rawUrl: String?, typeHint: String? = null): String? {
            val cleaned = fixUrlNull(
                rawUrl?.replace("\\/", "/")?.replace("&amp;", "&")?.trim()
            ) ?: return null
            if (!addedVideos.add(cleaned)) return null

            val isHls = cleaned.contains(".m3u8", true) ||
                typeHint?.contains("hls", true) == true ||
                typeHint?.contains("mpegurl", true) == true
            val extHint = if (isHls) ".m3u8" else ".mp4"
            return SniProxyManager.wrapUrl(cleaned, extHint)
        }

        fun emitSubtitle(
            rawUrl: String?,
            rawLabel: String?,
            rawFormat: String?,
            langCode: String?
        ) {
            val cleaned = fixUrlNull(
                rawUrl?.replace("\\/", "/")?.replace("&amp;", "&")?.trim()
            ) ?: return
            if (!addedSubs.add(cleaned)) return

            val fmt = rawFormat?.trim()?.lowercase()?.removePrefix(".")
            val extHint = when {
                fmt == "srt" || cleaned.contains(".srt", true) -> ".srt"
                fmt == "ass" || fmt == "ssa" ||
                    cleaned.contains(".ass", true) || cleaned.contains(".ssa", true) -> ".ass"
                else -> ".vtt"
            }

            val label = rawLabel?.trim()?.takeIf { it.isNotBlank() } ?: when (langCode?.trim()?.lowercase()) {
                "ar", "ara" -> "Arabic"
                "en", "eng" -> "English"
                "ku", "ckb", "kmr" -> "Kurdish"
                "tr", "tur" -> "Turkish"
                "fr", "fre" -> "French"
                else -> langCode?.takeIf { it.isNotBlank() } ?: "Arabic"
            }

            val proxiedSubUrl = SniProxyManager.wrapUrl(cleaned, extHint) ?: return
            subtitleCallback.invoke(
                SubtitleFile(
                    lang = label,
                    url = proxiedSubUrl
                )
            )
        }

        val qualitiesMatch = Regex(
            """(?:const|let|var)\s+qualitiesRaw\s*=\s*(\{[\s\S]*?\})\s*;""",
            RegexOption.DOT_MATCHES_ALL
        ).find(html)?.groupValues?.get(1)

        if (!qualitiesMatch.isNullOrBlank()) {
            val qualitiesJson = tryParseJson<Map<String, QualityItem>>(qualitiesMatch)
            if (qualitiesJson != null) {
                for ((label, info) in qualitiesJson) {
                    val proxiedUrl = prepareVideoUrl(info.url, info.type) ?: continue
                    val cleanLabel = if (label.endsWith("p", true)) label else "${label}p"
                    callback.invoke(
                        newExtractorLink(
                            source = name,
                            name = "$name $cleanLabel",
                            url = proxiedUrl,
                        ) {
                            this.quality = getQualityFromName(label)
                        }
                    )
                    foundLinks = true
                }
            }
        }

        if (!foundLinks) {
            val fallbackUrl = Regex("""(?:const|let|var)\s+fallbackUrl\s*=\s*['"]([^'"]+)['"]""")
                .find(html)?.groupValues?.get(1)
            val fallbackType = Regex("""(?:const|let|var)\s+fallbackType\s*=\s*['"]([^'"]+)['"]""")
                .find(html)?.groupValues?.get(1)
            val proxiedUrl = prepareVideoUrl(fallbackUrl, fallbackType)
            if (proxiedUrl != null) {
                callback.invoke(
                    newExtractorLink(
                        source = name,
                        name = "$name Standard",
                        url = proxiedUrl,
                    ) {
                        this.quality = Qualities.P720.value
                    }
                )
                foundLinks = true
            }
        }

        if (!foundLinks) {
            for (el in document.select("video source[src], video[src]")) {
                val proxiedUrl = prepareVideoUrl(el.attr("src"), el.attr("type")) ?: continue
                callback.invoke(
                    newExtractorLink(
                        source = name,
                        name = "$name Direct",
                        url = proxiedUrl,
                    ) {
                        this.quality = Qualities.P720.value
                    }
                )
                foundLinks = true
            }
        }

        val jsSubPatterns = listOf(
            Regex("""buildSubtitleTracks\s*\(\s*(\[\s*\{[\s\S]*?\}\s*\])\s*\)""", RegexOption.DOT_MATCHES_ALL),
            Regex("""(?:const|let|var)\s+subtitlesRaw\s*=\s*(\[\s*\{[\s\S]*?\}\s*\])\s*;?""", RegexOption.DOT_MATCHES_ALL)
        )
        for (pattern in jsSubPatterns) {
            val jsonArrayStr = pattern.find(html)?.groupValues?.get(1) ?: continue
            val subsJson = tryParseJson<List<SubtitleItem>>(jsonArrayStr) ?: continue
            for (sub in subsJson) {
                emitSubtitle(
                    rawUrl = sub.path,
                    rawLabel = sub.label,
                    rawFormat = sub.format,
                    langCode = sub.langCode
                )
            }
        }

        for (track in document.select("track[src]")) {
            emitSubtitle(
                rawUrl = track.attr("src"),
                rawLabel = track.attr("label"),
                rawFormat = null,
                langCode = track.attr("srclang")
            )
        }

        return foundLinks
    }
    data class QualityItem(
        @JsonProperty("url") val url: String?,
        @JsonProperty("type") val type: String?
    )

    data class SubtitleItem(
        @JsonProperty("lang_code") val langCode: String?,
        @JsonProperty("label") val label: String?,
        @JsonProperty("format") val format: String?,
        @JsonProperty("path") val path: String?
    )
}
