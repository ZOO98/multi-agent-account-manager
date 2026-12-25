package com.ldjx.accountmanager

import android.app.Activity
import android.content.ClipData
import android.content.ClipDescription
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.net.Uri
import android.os.Build
import android.os.PersistableBundle
import android.os.SystemClock
import android.provider.Settings
import android.webkit.WebView
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.OnBackPressedCallback
import androidx.activity.result.ActivityResultLauncher
import androidx.activity.result.contract.ActivityResultContracts
import androidx.browser.customtabs.CustomTabsClient
import androidx.browser.customtabs.CustomTabsIntent
import androidx.core.content.ContextCompat
import androidx.core.content.FileProvider
import androidx.core.view.WindowCompat
import androidx.webkit.ProfileStore
import androidx.webkit.WebViewFeature
import app.tauri.annotation.Command
import app.tauri.annotation.InvokeArg
import app.tauri.annotation.TauriPlugin
import app.tauri.plugin.Channel
import app.tauri.plugin.Invoke
import app.tauri.plugin.JSArray
import app.tauri.plugin.JSObject
import app.tauri.plugin.Plugin
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.RandomAccessFile
import java.net.HttpURLConnection
import java.net.URL
import java.security.MessageDigest
import java.util.Locale
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

internal object AccountSessionLanguage {
    private const val PREFS_NAME = "maam_ui_prefs"
    private const val PREF_ENGLISH_KEY = "ui_english"

    @Volatile
    var english = Locale.getDefault().language != "zh"

    fun init(context: Context) {
        val prefs = context.applicationContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        english = if (prefs.contains(PREF_ENGLISH_KEY)) {
            prefs.getBoolean(PREF_ENGLISH_KEY, english)
        } else {
            Locale.getDefault().language != "zh"
        }
    }

    fun setEnglish(context: Context, value: Boolean) {
        english = value
        context.applicationContext
            .getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .putBoolean(PREF_ENGLISH_KEY, value)
            .apply()
    }

    fun text(chinese: String, english: String): String = if (this.english) english else chinese

    fun localizeTitle(raw: String): String {
        if (!this.english) return raw
        return raw
            .replace("小豆 · 豆包", "Xiaodou · Doubao")
            .replace("小豆", "Xiaodou")
            .replace("已登录账号", "Signed-in account")
    }
}

@InvokeArg
class UiLanguageArgs {
    var english: Boolean = false
}

@InvokeArg
class UiThemeArgs {
    var dark: Boolean = false
}

@InvokeArg
class SubscribeEventsArgs {
    lateinit var channel: Channel
}

@InvokeArg
class OpenSessionArgs {
    var providerId: String = ""
    var providerName: String = ""
    var uuid: String = ""
    var alias: String = ""
    var autoAlias: Boolean = false
    var entryUrl: String = ""
    var allowedHosts: Array<String> = emptyArray()
    var proxyUrl: String? = null
    var timezone: String? = null
    var timezoneInitScript: String? = null
    var switchSeq: Long = 0L
    var viewInstanceId: Long = 0L
    var isColdStart: Boolean = false
    var desktopBridgeScript: String? = null
}

@InvokeArg
class EvalJsArgs {
    var switchSeq: Long = 0L
    var script: String = ""
}

@InvokeArg
class UpdateTitleArgs {
    var switchSeq: Long = 0L
    var title: String = ""
}

@InvokeArg
class CloseSessionArgs {
    var switchSeq: Long = 0L
}

@InvokeArg
class SaveDownloadArgs {
    var source: String = ""
    var filename: String = ""
    var mimeType: String = ""
}

@InvokeArg
class DeleteProfileArgs {
    var uuid: String = ""
}

@InvokeArg
class CopyProfileCookieArgs {
    var uuid: String = ""
    var url: String = ""
    var text: String? = null
}

@InvokeArg
class MobileCookieSpecArg {
    var name: String = ""
    var value: String = ""
    var domain: String = ""
    var path: String = "/"
    var secure: Boolean = true
    var httpOnly: Boolean = false
    var sameSite: String? = null
    var maxAgeSecs: Long? = null
}

@InvokeArg
class ImportProfileCookiesArgs {
    var uuid: String = ""
    var url: String = ""
    var cookies: Array<String> = emptyArray()
    var cookieSpecs: Array<MobileCookieSpecArg> = emptyArray()
    var clearHosts: Array<String> = emptyArray()
}

@InvokeArg
class ExportProfileCookiesArgs {
    var uuid: String = ""
    var allowedHosts: Array<String> = emptyArray()
    var urls: Array<String> = emptyArray()
}

@InvokeArg
class OpenExternalUrlArgs {
    var url: String = ""
}

@InvokeArg
class FetchTextArgs {
    var url: String = ""
    var userAgent: String = ""
    var accept: String? = null
}

@InvokeArg
class HttpRequestArgs {
    var method: String = "GET"
    var url: String = ""
    var headers: Map<String, String>? = null
    var body: String? = null
}

@InvokeArg
class DownloadApkArgs {
    var url: String = ""
    var sha256: String? = null
    var filename: String = ""
    var userAgent: String = ""
}

@TauriPlugin
class AccountSessionPlugin(private val activity: Activity) : Plugin(activity) {
    init {
        AccountSessionLanguage.init(activity)
    }

    @Volatile
    private var lastDownloadedUrl: String? = null

    @Volatile
    private var lastDownloadedPath: String? = null

    @Volatile
    private var lastBackPressMs: Long = 0L

    @Volatile
    private var backCallbackInstalled: Boolean = false

    private val localNetPermSeq = AtomicInteger(0)

    override fun load(webView: WebView) {
        if (backCallbackInstalled) return
        val compActivity = activity as? ComponentActivity ?: return
        backCallbackInstalled = true
        activity.runOnUiThread {
            if (activity.isFinishing || activity.isDestroyed) return@runOnUiThread
            runCatching {
                compActivity.onBackPressedDispatcher.addCallback(
                    compActivity,
                    object : OnBackPressedCallback(true) {
                        override fun handleOnBackPressed() {
                            runCatching {
                                webView.evaluateJavascript(
                                    "(function(){ try { return typeof window.__maamHandleAndroidBack === 'function' ? Boolean(window.__maamHandleAndroidBack()) : false; } catch (_) { return false; } })()"
                                ) { result ->
                                    if (result != "true") {
                                        val now = SystemClock.elapsedRealtime()
                                        if (lastBackPressMs > 0L && now - lastBackPressMs <= 2000L) {
                                            lastBackPressMs = 0L
                                            activity.moveTaskToBack(true)
                                        } else {
                                            lastBackPressMs = now
                                            Toast.makeText(
                                                activity,
                                                AccountSessionLanguage.text("再按一次返回退出应用", "Press back again to exit"),
                                                Toast.LENGTH_SHORT
                                            ).show()
                                        }
                                    }
                                }
                            }
                        }
                    }
                )
            }
        }
    }

    @Command
    fun setUiLanguage(invoke: Invoke) {
        AccountSessionLanguage.setEnglish(activity, invoke.parseArgs(UiLanguageArgs::class.java).english)
        invoke.resolve(JSObject())
    }

    @Command
    fun setUiTheme(invoke: Invoke) {
        val dark = invoke.parseArgs(UiThemeArgs::class.java).dark
        activity.applicationContext
            .getSharedPreferences("maam_ui_prefs", Context.MODE_PRIVATE)
            .edit()
            .putBoolean("effective_dark", dark)
            .apply()
        activity.runOnUiThread {
            runCatching {
                val window = activity.window ?: return@runCatching
                val bgColor = if (dark) Color.parseColor("#0F141F") else Color.parseColor("#F5F7FB")
                window.decorView.setBackgroundColor(bgColor)
                window.statusBarColor = Color.TRANSPARENT
                window.navigationBarColor = Color.TRANSPARENT
                WindowCompat.getInsetsController(window, window.decorView).apply {
                    isAppearanceLightStatusBars = !dark
                    isAppearanceLightNavigationBars = !dark
                }
            }
        }
        invoke.resolve(JSObject())
    }

    @Command
    fun subscribeEvents(invoke: Invoke) {
        val args = invoke.parseArgs(SubscribeEventsArgs::class.java)
        AccountSessionCoordinator.setEventChannel(activity.applicationContext, args.channel)
        invoke.resolve(JSObject())
    }

    @Command
    fun checkCapabilities(invoke: Invoke) {
        activity.runOnUiThread {
            try {
                val hasMultiProfile = runCatching {
                    WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)
                }.getOrDefault(false)
                val profiles = JSArray()
                var loadedFromProfileStore = false
                if (hasMultiProfile) {
                    loadedFromProfileStore = runCatching {
                        for (name in ProfileStore.getInstance().allProfileNames) {
                            profiles.put(name)
                        }
                        true
                    }.getOrDefault(false)
                }
                if (!loadedFromProfileStore) {
                    for (name in LegacyCookieVault.allProfileNames(activity)) {
                        profiles.put(name)
                    }
                }
                val ret = JSObject().apply {
                    put("multiProfileSupported", true)
                    put("profileNames", profiles)
                }
                invoke.resolve(ret)
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("检测 Android WebView 能力异常", "Failed to check Android WebView capabilities"))
            }
        }
    }

    @Command
    fun openAccountSession(invoke: Invoke) {
        try {
            val args = invoke.parseArgs(OpenSessionArgs::class.java)
            activity.runOnUiThread {
                try {
                    val hasMultiProfile = WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)
                    if (hasMultiProfile) {
                        if (args.isColdStart) {
                            val allNames = ProfileStore.getInstance().allProfileNames
                            if (!allNames.contains(args.uuid)) {
                                invoke.reject(AccountSessionLanguage.text("已提交账号的 Profile 不存在", "Account profile does not exist"))
                                return@runOnUiThread
                            }
                        }
                    } else {
                        if (args.isColdStart && !LegacyCookieVault.allProfileNames(activity).contains(args.uuid)) {
                            invoke.reject(AccountSessionLanguage.text("已提交账号的 Profile 不存在", "Account profile does not exist"))
                            return@runOnUiThread
                        }
                        LegacyCookieVault.ensureProfile(activity, args.uuid)
                    }

                    val spec = AndroidAccountSessionSpec(
                        providerId = args.providerId,
                        providerName = args.providerName,
                        uuid = args.uuid,
                        alias = args.alias,
                        autoAlias = args.autoAlias,
                        entryUrl = args.entryUrl,
                        allowedHosts = args.allowedHosts.toList(),
                        timezone = args.timezone,
                        timezoneInitScript = args.timezoneInitScript,
                        proxyUrl = args.proxyUrl,
                        switchSeq = args.switchSeq,
                        viewInstanceId = args.viewInstanceId,
                        isColdStart = args.isColdStart,
                        desktopBridgeScript = args.desktopBridgeScript,
                    )

                    val existing = AccountSessionCoordinator.beginSession(spec)
                    if (!AccountSessionCoordinator.isCurrent(spec.switchSeq, spec.viewInstanceId)) {
                        invoke.reject(AccountSessionLanguage.text("切换请求已过期", "Switch request expired"))
                        return@runOnUiThread
                    }
                    if (existing != null && !existing.isFinishing && !existing.isDestroyed) {
                        existing.bindSessionSpec(spec)
                    } else {
                        val intent = Intent(activity, AccountWebActivity::class.java).apply {
                            addFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP)
                        }
                        activity.startActivity(intent)
                    }
                    invoke.resolve(JSObject())
                } catch (t: Throwable) {
                    val detail = t.message ?: t.javaClass.simpleName
                    invoke.reject(AccountSessionLanguage.text("打开账号会话失败: $detail", "Failed to open account session: $detail"))
                }
            }
        } catch (t: Throwable) {
            val detail = t.message ?: t.javaClass.simpleName
            invoke.reject(AccountSessionLanguage.text("打开账号会话失败: $detail", "Failed to open account session: $detail"))
        }
    }

    @Command
    fun updateAccountTitle(invoke: Invoke) {
        val args = invoke.parseArgs(UpdateTitleArgs::class.java)
        activity.runOnUiThread {
            AccountSessionCoordinator.markCommittedAndReveal(args.switchSeq, args.title)
            invoke.resolve(JSObject())
        }
    }

    @Command
    fun evalActiveWebviewJs(invoke: Invoke) {
        val args = invoke.parseArgs(EvalJsArgs::class.java)
        activity.runOnUiThread {
            AccountSessionCoordinator.currentActivityIfMatching(args.switchSeq)
                ?.evaluateMainWebViewJs(args.script)
            invoke.resolve(JSObject())
        }
    }

    @Command
    fun closeActiveSession(invoke: Invoke) {
        val args = invoke.parseArgs(CloseSessionArgs::class.java)
        activity.runOnUiThread {
            val previous = AccountSessionCoordinator.currentActiveSpec()
            val act = AccountSessionCoordinator.invalidateAndClose(args.switchSeq)
            act?.closeAndFinishFromManager(keepPage = previous != null && args.switchSeq > previous.switchSeq)
            invoke.resolve(JSObject())
        }
    }

    @Command
    fun deleteProfile(invoke: Invoke) {
        val args = invoke.parseArgs(DeleteProfileArgs::class.java)
        activity.runOnUiThread {
            try {
                if (!WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)) {
                    RecentAccountPages.discardProfile(args.uuid)
                    LegacyCookieVault.deleteProfile(activity, args.uuid)
                    invoke.resolve(JSObject())
                    return@runOnUiThread
                }
                if (AccountSessionCoordinator.isUuidActive(args.uuid)) {
                    invoke.reject(AccountSessionLanguage.text("目标 Profile 视图尚未销毁", "Target profile view is still active"))
                    return@runOnUiThread
                }
                RecentAccountPages.discardProfile(args.uuid)
                val store = ProfileStore.getInstance()
                if (store.allProfileNames.contains(args.uuid)) {
                    val deleted = store.deleteProfile(args.uuid)
                    if (!deleted) {
                        invoke.reject(AccountSessionLanguage.text("系统 Profile 正在被占用，待下次启动重试", "System profile is busy; retry after restart"))
                        return@runOnUiThread
                    }
                }
                invoke.resolve(JSObject())
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("删除 Android Profile 失败", "Failed to delete Android profile"))
            }
        }
    }

    @Command
    fun copyProfileCookie(invoke: Invoke) {
        val args = invoke.parseArgs(CopyProfileCookieArgs::class.java)
        activity.runOnUiThread {
            try {
                val cookies = if (!args.text.isNullOrEmpty()) {
                    args.text!!
                } else if (!WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)) {
                    LegacyCookieVault.getCookieForUrl(activity, args.uuid, args.url)
                } else {
                    ProfileStore.getInstance().getProfile(args.uuid)
                        ?.cookieManager?.getCookie(args.url)
                }
                if (cookies.isNullOrEmpty()) {
                    invoke.reject(AccountSessionLanguage.text("该账号暂无可复制的 Cookie，请先登录", "No cookies to copy yet. Please sign in first."))
                    return@runOnUiThread
                }
                val clipboard = activity.getSystemService(ClipboardManager::class.java)
                if (clipboard == null) {
                    invoke.reject(AccountSessionLanguage.text("无法写入系统剪贴板，请重试", "Failed to write to clipboard. Please retry."))
                    return@runOnUiThread
                }
                val clip = ClipData.newPlainText("Cookie", cookies)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    clip.description.extras = PersistableBundle().apply {
                        putBoolean(ClipDescription.EXTRA_IS_SENSITIVE, true)
                    }
                }
                clipboard.setPrimaryClip(clip)
                invoke.resolve(JSObject())
            } catch (error: Throwable) {
                invoke.reject(AccountSessionLanguage.text("复制 Cookie 失败，请稍后重试", "Failed to copy cookies. Please retry later."))
            }
        }
    }

    @Command
    fun importProfileCookies(invoke: Invoke) {
        val args = invoke.parseArgs(ImportProfileCookiesArgs::class.java)
        activity.runOnUiThread {
            try {
                val pairs = ArrayList<Pair<String, String>>()
                if (args.cookieSpecs.isNotEmpty()) {
                    for (spec in args.cookieSpecs) {
                        val name = spec.name.trim()
                        if (name.isEmpty()) continue
                        val rawDom = spec.domain.trim().lowercase()
                        val bareHost = rawDom.trimStart('.')
                        val targetUrl = if (bareHost.isNotEmpty() && !bareHost.contains('/') && !bareHost.contains(' ')) {
                            "https://$bareHost/"
                        } else {
                            args.url
                        }
                        val path = spec.path.ifBlank { "/" }
                        val maxAge = (spec.maxAgeSecs ?: 604800L).coerceIn(60L, 365L * 86400L)
                        val sb = StringBuilder()
                        sb.append(name).append('=').append(spec.value)
                        if (!name.startsWith("__Host-") && rawDom.startsWith(".")) {
                            sb.append("; Domain=").append(rawDom)
                        }
                        sb.append("; Path=").append(path)
                        sb.append("; Max-Age=").append(maxAge)
                        if (spec.secure) sb.append("; Secure")
                        if (spec.httpOnly) sb.append("; HttpOnly")
                        when (spec.sameSite?.trim()?.lowercase()) {
                            "lax" -> sb.append("; SameSite=Lax")
                            "strict" -> sb.append("; SameSite=Strict")
                            "none", "no_restriction" -> sb.append("; SameSite=None")
                        }
                        pairs.add(Pair(targetUrl, sb.toString()))
                    }
                } else {
                    for (header in args.cookies) {
                        if (header.isNotBlank()) {
                            val targetUrl = resolveCookieTargetUrl(header, args.url)
                            pairs.add(Pair(targetUrl, header))
                        }
                    }
                }
                if (pairs.isEmpty()) {
                    invoke.reject(AccountSessionLanguage.text("未生成可写入 Android 容器的 Cookie，请检查格式", "No valid cookies found for Android profile. Check format."))
                    return@runOnUiThread
                }
                RecentAccountPages.discardProfile(args.uuid)
                if (!WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)) {
                    LegacyCookieVault.setCookies(activity, args.uuid, pairs, args.clearHosts.toList()) {
                        invoke.resolve(JSObject())
                    }
                    return@runOnUiThread
                }
                val cookieManager = ProfileStore.getInstance().getOrCreateProfile(args.uuid).cookieManager
                cookieManager.setAcceptCookie(true)
                val clearOps = ArrayList<Pair<String, String>>()
                for (rawHost in args.clearHosts) {
                    val host = rawHost.trim().trimStart('.').lowercase()
                    if (host.isEmpty() || host.contains('/') || host.contains(' ')) continue
                    val hostUrl = "https://$host/"
                    val existing = cookieManager.getCookie(hostUrl)
                    if (!existing.isNullOrBlank()) {
                        for (part in existing.split(';')) {
                            val eq = part.indexOf('=')
                            if (eq <= 0) continue
                            val cname = part.substring(0, eq).trim()
                            if (cname.isEmpty()) continue
                            clearOps.add(Pair(hostUrl, "$cname=; Path=/; Max-Age=0"))
                            if (!cname.startsWith("__Host-")) {
                                clearOps.add(Pair(hostUrl, "$cname=; Domain=.$host; Path=/; Max-Age=0"))
                            }
                        }
                    }
                }
                val writeNewPairs = {
                    val remaining = AtomicInteger(pairs.size)
                    for ((targetUrl, header) in pairs) {
                        cookieManager.setCookie(targetUrl, header) {
                            if (remaining.decrementAndGet() == 0) {
                                cookieManager.flush()
                                invoke.resolve(JSObject())
                            }
                        }
                    }
                }
                if (clearOps.isEmpty()) {
                    writeNewPairs()
                } else {
                    val clearRemaining = AtomicInteger(clearOps.size)
                    for ((clearUrl, clearHeader) in clearOps) {
                        cookieManager.setCookie(clearUrl, clearHeader) {
                            if (clearRemaining.decrementAndGet() == 0) {
                                writeNewPairs()
                            }
                        }
                    }
                }
            } catch (error: Throwable) {
                invoke.reject(AccountSessionLanguage.text("导入 Cookie 失败，请检查格式后重试", "Failed to import cookies. Check format and retry."))
            }
        }
    }

    private fun resolveCookieTargetUrl(header: String, fallbackUrl: String): String {
        val parts = header.split(';')
        for (i in 1 until parts.size) {
            val kv = parts[i].trim()
            if (kv.startsWith("domain=", ignoreCase = true)) {
                val rawDomain = kv.substring(7).trim().trim('.', ' ', '"')
                if (rawDomain.isNotEmpty() && !rawDomain.contains('/') && !rawDomain.contains(' ')) {
                    return "https://$rawDomain/"
                }
            }
        }
        return fallbackUrl
    }

    @Command
    fun exportProfileCookies(invoke: Invoke) {
        val args = invoke.parseArgs(ExportProfileCookiesArgs::class.java)
        activity.runOnUiThread {
            try {
                if (!WebViewFeature.isFeatureSupported(WebViewFeature.MULTI_PROFILE)) {
                    val ret = JSObject().apply {
                        put("cookies", LegacyCookieVault.exportCookies(activity, args.uuid, args.urls.toList(), args.allowedHosts.toList()))
                    }
                    invoke.resolve(ret)
                    return@runOnUiThread
                }
                val profileStore = ProfileStore.getInstance()
                val cookieManager = profileStore.getProfile(args.uuid)?.cookieManager
                    ?: if (profileStore.allProfileNames.contains(args.uuid)) {
                        profileStore.getOrCreateProfile(args.uuid).cookieManager
                    } else {
                        null
                    }
                val arr = JSArray()
                val allowedSet = args.allowedHosts
                    .map { it.trim().trimStart('.').lowercase() }
                    .filter { it.isNotEmpty() }
                    .toSet()
                if (cookieManager != null) {
                    val seen = HashSet<String>()
                    val parentExported = HashMap<String, String>()
                    val orderedUrls = args.urls
                        .map { it.trim() }
                        .filter { it.isNotEmpty() }
                        .sortedBy { rawUrl ->
                            val h = try {
                                Uri.parse(rawUrl).host?.lowercase()?.trimStart('.') ?: ""
                            } catch (_: Throwable) {
                                ""
                            }
                            if (allowedSet.contains(h)) 0 else 1
                        }
                    for (u in orderedUrls) {
                        val host = try {
                            Uri.parse(u).host?.lowercase()?.trimStart('.') ?: ""
                        } catch (_: Throwable) {
                            ""
                        }
                        if (host.isEmpty()) continue
                        val isRootAllowed = allowedSet.contains(host)
                        val parentRoot = if (!isRootAllowed) {
                            allowedSet.firstOrNull { root -> host.endsWith(".$root") }
                        } else {
                            null
                        }
                        val rawCookie = cookieManager.getCookie(u) ?: continue
                        for (pair in rawCookie.split(';')) {
                            val trimmed = pair.trim()
                            val eqIdx = trimmed.indexOf('=')
                            if (eqIdx <= 0) continue
                            val name = trimmed.substring(0, eqIdx).trim()
                            val value = trimmed.substring(eqIdx + 1).trim()
                            if (name.isEmpty()) continue
                            if (parentRoot != null && parentExported["$parentRoot|$name"] == value) {
                                continue
                            }
                            val dedupKey = "$host|$name"
                            if (!seen.add(dedupKey)) continue
                            if (isRootAllowed) {
                                parentExported["$host|$name"] = value
                            }
                            val exportedDomain = if (!name.startsWith("__Host-") && isRootAllowed) {
                                ".$host"
                            } else {
                                host
                            }
                            val item = JSObject().apply {
                                put("name", name)
                                put("value", value)
                                put("domain", exportedDomain)
                                put("path", "/")
                                put("secure", u.startsWith("https://", ignoreCase = true))
                                put("httpOnly", false)
                                put("maxAgeSecs", 604800L)
                            }
                            arr.put(item)
                        }
                    }
                }
                val ret = JSObject().apply {
                    put("cookies", arr)
                }
                invoke.resolve(ret)
            } catch (error: Throwable) {
                invoke.reject(AccountSessionLanguage.text("导出 Cookie 失败，请稍后重试", "Failed to export cookies. Please retry later."))
            }
        }
    }

    @Command
    fun openExternalUrl(invoke: Invoke) {
        val args = invoke.parseArgs(OpenExternalUrlArgs::class.java)
        activity.runOnUiThread {
            try {
                val uri = Uri.parse(args.url)
                val scheme = uri.scheme?.lowercase() ?: ""
                if (scheme != "http" && scheme != "https") {
                    invoke.reject(AccountSessionLanguage.text("仅允许打开 http/https 外部链接", "Only http/https external URLs are allowed"))
                    return@runOnUiThread
                }
                val intent = Intent(Intent.ACTION_VIEW, uri).apply {
                    addCategory(Intent.CATEGORY_BROWSABLE)
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
                activity.startActivity(intent)
                invoke.resolve(JSObject())
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("无法调用系统浏览器打开链接", "Failed to open URL in system browser"))
            }
        }
    }

    @Command
    fun openAuthTab(invoke: Invoke) {
        val args = invoke.parseArgs(OpenExternalUrlArgs::class.java)
        activity.runOnUiThread {
            try {
                val uri = Uri.parse(args.url)
                val scheme = uri.scheme?.lowercase() ?: ""
                if (scheme != "http" && scheme != "https") {
                    invoke.reject(AccountSessionLanguage.text("仅允许打开 http/https 授权链接", "Only http/https authorization URLs are allowed"))
                    return@runOnUiThread
                }
                val customTabPkg = runCatching {
                    CustomTabsClient.getPackageName(activity, null)
                }.getOrNull()
                if (!customTabPkg.isNullOrBlank()) {
                    val customTabsIntent = CustomTabsIntent.Builder()
                        .setShowTitle(true)
                        .setShareState(CustomTabsIntent.SHARE_STATE_OFF)
                        .setInstantAppsEnabled(false)
                        .build()
                    customTabsIntent.intent.`package` = customTabPkg
                    try {
                        customTabsIntent.launchUrl(activity, uri)
                    } catch (_: Throwable) {
                        val fallback = Intent(Intent.ACTION_VIEW, uri).apply {
                            addCategory(Intent.CATEGORY_BROWSABLE)
                        }
                        activity.startActivity(fallback)
                    }
                } else {
                    val fallback = Intent(Intent.ACTION_VIEW, uri).apply {
                        addCategory(Intent.CATEGORY_BROWSABLE)
                    }
                    activity.startActivity(fallback)
                }
                invoke.resolve(JSObject())
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("无法打开授权弹窗", "Unable to open auth tab"))
            }
        }
    }

    @Command
    fun fetchText(invoke: Invoke) {
        val args = invoke.parseArgs(FetchTextArgs::class.java)
        thread(name = "maam-update-fetch") {
            var conn: HttpURLConnection? = null
            try {
                conn = openHttpConnection(args.url, args.userAgent, args.accept, 20_000)
                val status = conn.responseCode
                val stream = if (status in 200..299) conn.inputStream else conn.errorStream
                val body = if (stream != null) {
                    stream.use { input ->
                        val out = ByteArrayOutputStream()
                        val buf = ByteArray(8192)
                        var totalRead = 0
                        while (true) {
                            val n = input.read(buf)
                            if (n <= 0) break
                            totalRead += n
                            if (totalRead > 2 * 1024 * 1024) {
                                throw IllegalStateException(AccountSessionLanguage.text("响应内容过大", "Response body too large"))
                            }
                            out.write(buf, 0, n)
                        }
                        out.toString(Charsets.UTF_8.name())
                    }
                } else {
                    ""
                }
                val ret = JSObject().apply {
                    put("status", status)
                    put("body", body)
                }
                invoke.resolve(ret)
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("网络请求失败", "Network request failed"))
            } finally {
                conn?.disconnect()
            }
        }
    }

    @Command
    fun httpRequest(invoke: Invoke) {
        val args = invoke.parseArgs(HttpRequestArgs::class.java)
        thread(name = "maam-relay-http") {
            var conn: HttpURLConnection? = null
            try {
                val method = args.method.uppercase()
                if (method !in setOf("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")) {
                    throw IllegalArgumentException(AccountSessionLanguage.text("不支持的 HTTP 方法", "Unsupported HTTP method"))
                }
                val parsed = URL(args.url)
                val allowLocalHttp =
                    parsed.protocol.equals("http", ignoreCase = true) && isPrivateOrLocalHost(parsed.host ?: "")
                if (!parsed.protocol.equals("https", ignoreCase = true) && !allowLocalHttp) {
                    throw IllegalArgumentException(AccountSessionLanguage.text("仅允许 HTTPS 或局域网内网 WebDAV 地址", "Only HTTPS or private LAN HTTP URLs are allowed"))
                }
                conn = (parsed.openConnection() as HttpURLConnection).apply {
                    instanceFollowRedirects = false
                    connectTimeout = 15_000
                    readTimeout = 60_000
                    requestMethod = method
                    useCaches = false
                    args.headers?.forEach { (k, v) ->
                        setRequestProperty(k, v)
                    }
                    if (args.body != null && (method == "POST" || method == "PUT" || method == "PATCH")) {
                        doOutput = true
                        val bytes = args.body!!.toByteArray(Charsets.UTF_8)
                        setFixedLengthStreamingMode(bytes.size)
                        outputStream.use { it.write(bytes) }
                    }
                }
                val status = conn.responseCode
                val stream = if (status in 200..299) conn.inputStream else conn.errorStream
                val body = if (stream != null) {
                    stream.use { input ->
                        val out = ByteArrayOutputStream()
                        val buf = ByteArray(8192)
                        var totalRead = 0
                        while (true) {
                            val n = input.read(buf)
                            if (n <= 0) break
                            totalRead += n
                            if (totalRead > 24 * 1024 * 1024) {
                                throw IllegalStateException(AccountSessionLanguage.text("响应内容过大", "Response body too large"))
                            }
                            out.write(buf, 0, n)
                        }
                        out.toString(Charsets.UTF_8.name())
                    }
                } else {
                    ""
                }
                val ret = JSObject().apply {
                    put("status", status)
                    put("body", body)
                }
                invoke.resolve(ret)
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("网络请求失败", "Network request failed"))
            } finally {
                conn?.disconnect()
            }
        }
    }

    private fun isPrivateOrLocalHost(host: String): Boolean {
        val lower = host.trim().lowercase()
        if (lower == "localhost" || lower.endsWith(".local") || lower == "127.0.0.1" || lower == "::1" || lower == "[::1]") {
            return true
        }
        val parts = lower.split(".").mapNotNull { it.toIntOrNull() }
        if (parts.size != 4 || parts.any { it !in 0..255 }) {
            return false
        }
        if (parts[0] == 10 || parts[0] == 127) return true
        if (parts[0] == 192 && parts[1] == 168) return true
        if (parts[0] == 172 && parts[1] in 16..31) return true
        if (parts[0] == 169 && parts[1] == 254) return true
        return false
    }

    @Command
    fun downloadAndInstallApk(invoke: Invoke) {
        val args = invoke.parseArgs(DownloadApkArgs::class.java)
        thread(name = "maam-update-apk") {
            val rawName = args.filename.substringAfterLast('/').substringAfterLast('\\').trim()
            val safeName = rawName
                .replace(Regex("""[^A-Za-z0-9._-]"""), "_")
                .trimStart('.')
                .ifEmpty { "update.apk" }
                .let { if (it.endsWith(".apk", ignoreCase = true)) it else "$it.apk" }
            val updatesDir = File(activity.cacheDir, "updates").apply { mkdirs() }
            val targetFile = File(updatesDir, safeName)
            val partFile = File(updatesDir, "$safeName.part")
            val expectedSha = args.sha256?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }

            try {
                val canReuse = targetFile.exists() && targetFile.length() > 0L && (
                    (expectedSha != null && computeSha256Hex(targetFile) == expectedSha) ||
                        (expectedSha == null && lastDownloadedUrl == args.url && lastDownloadedPath == targetFile.absolutePath)
                )

                if (!canReuse) {
                    AccountSessionCoordinator.emitUpdateProgress(
                        stage = "downloading",
                        downloaded = 0L,
                        total = null,
                        percent = 0,
                        message = AccountSessionLanguage.text("正在测速选择最快下载源...", "Selecting fastest download source…"),
                    )
                    val candidates = buildUpdateCandidateUrls(args.url, expectedSha != null)
                    val probe = probeFastestUpdateSource(candidates, args.userAgent)
                    var downloaded = 0L
                    var totalBytes = probe.totalBytes
                    var verified = false

                    try {
                        downloaded = downloadUpdateFromProbe(probe, args.userAgent, partFile)
                        if (totalBytes == null && downloaded > 0L) totalBytes = downloaded
                        AccountSessionCoordinator.emitUpdateProgress(
                            stage = "verifying",
                            downloaded = downloaded,
                            total = totalBytes,
                            percent = 100,
                            message = AccountSessionLanguage.text("正在校验安装包完整性...", "Verifying installer integrity…"),
                        )
                        val actualSha = computeSha256Hex(partFile)
                        if (expectedSha != null && actualSha != expectedSha) {
                            partFile.delete()
                            throw IllegalStateException(AccountSessionLanguage.text("安装包 SHA-256 校验失败，请重试", "Installer SHA-256 verification failed. Please retry."))
                        }
                        verified = true
                    } catch (primaryErr: Throwable) {
                        if (partFile.exists()) {
                            partFile.delete()
                        }
                        if (probe.url == args.url) {
                            throw primaryErr
                        }
                        AccountSessionCoordinator.emitUpdateProgress(
                            stage = "downloading",
                            downloaded = 0L,
                            total = null,
                            percent = 0,
                            message = AccountSessionLanguage.text("加速源异常，正在切换 GitHub 官方源重试...", "Mirror failed, falling back to GitHub…"),
                        )
                        val fallbackProbe = probeFastestUpdateSource(listOf(args.url), args.userAgent)
                        downloaded = downloadUpdateFromProbe(fallbackProbe, args.userAgent, partFile)
                        totalBytes = fallbackProbe.totalBytes ?: downloaded.takeIf { it > 0L }
                        AccountSessionCoordinator.emitUpdateProgress(
                            stage = "verifying",
                            downloaded = downloaded,
                            total = totalBytes,
                            percent = 100,
                            message = AccountSessionLanguage.text("正在校验安装包完整性...", "Verifying installer integrity…"),
                        )
                        val actualSha = computeSha256Hex(partFile)
                        if (expectedSha != null && actualSha != expectedSha) {
                            partFile.delete()
                            throw IllegalStateException(AccountSessionLanguage.text("安装包 SHA-256 校验失败，请重试", "Installer SHA-256 verification failed. Please retry."))
                        }
                        verified = true
                    }

                    if (!verified) {
                        throw IllegalStateException(AccountSessionLanguage.text("下载更新包失败", "Failed to download update"))
                    }

                    if (targetFile.exists()) {
                        targetFile.delete()
                    }
                    if (!partFile.renameTo(targetFile)) {
                        FileInputStream(partFile).use { input ->
                            FileOutputStream(targetFile).use { output ->
                                input.copyTo(output)
                                output.fd.sync()
                            }
                        }
                        partFile.delete()
                    }

                    updatesDir.listFiles()?.forEach { f ->
                        if (f.name != targetFile.name) {
                            f.delete()
                        }
                    }
                    lastDownloadedUrl = args.url
                    lastDownloadedPath = targetFile.absolutePath
                }

                activity.runOnUiThread {
                    try {
                        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O && !activity.packageManager.canRequestPackageInstalls()) {
                            val permIntent = Intent(
                                Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                                Uri.parse("package:${activity.packageName}"),
                            ).apply {
                                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                            }
                            activity.startActivity(permIntent)
                            val msg = AccountSessionLanguage.text(
                                "请先开启“允许安装未知来源应用”，开启后返回再次点击安装",
                                "Enable \"Install unknown apps\" in settings, then return and tap Install again.",
                            )
                            AccountSessionCoordinator.emitUpdateProgress(
                                stage = "needs_permission",
                                downloaded = targetFile.length(),
                                total = targetFile.length(),
                                percent = 100,
                                message = msg,
                            )
                            val ret = JSObject().apply {
                                put("status", "needs_permission")
                                put("message", msg)
                            }
                            invoke.resolve(ret)
                            return@runOnUiThread
                        }

                        val apkUri = FileProvider.getUriForFile(
                            activity,
                            "${activity.packageName}.fileprovider",
                            targetFile,
                        )
                        val installIntent = Intent(Intent.ACTION_VIEW).apply {
                            setDataAndType(apkUri, "application/vnd.android.package-archive")
                            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION)
                        }
                        activity.startActivity(installIntent)
                        val msg = AccountSessionLanguage.text(
                            "已调起系统安装器，请按提示完成覆盖更新",
                            "System installer opened. Follow prompts to update.",
                        )
                        AccountSessionCoordinator.emitUpdateProgress(
                            stage = "ready",
                            downloaded = targetFile.length(),
                            total = targetFile.length(),
                            percent = 100,
                            message = msg,
                        )
                        val ret = JSObject().apply {
                            put("status", "installer_launched")
                            put("message", msg)
                        }
                        invoke.resolve(ret)
                    } catch (t: Throwable) {
                        val err = t.message ?: AccountSessionLanguage.text("调起系统安装器失败", "Failed to open system installer")
                        AccountSessionCoordinator.emitUpdateProgress("error", 0L, null, null, err)
                        invoke.reject(err)
                    }
                }
            } catch (t: Throwable) {
                if (partFile.exists()) {
                    partFile.delete()
                }
                val err = t.message ?: AccountSessionLanguage.text("下载更新包失败", "Failed to download update")
                AccountSessionCoordinator.emitUpdateProgress("error", 0L, null, null, err)
                invoke.reject(err)
            }
        }
    }

    private data class UpdateSourceProbe(
        val url: String,
        val supportsRange: Boolean,
        val totalBytes: Long?,
        val label: String,
    )

    private fun buildUpdateCandidateUrls(originalUrl: String, hasSha256: Boolean): List<String> {
        val list = mutableListOf(originalUrl)
        if (hasSha256 && originalUrl.startsWith("https://github.com/", ignoreCase = true)) {
            list.add("https://hk.gh-proxy.com/$originalUrl")
            list.add("https://edgeone.gh-proxy.com/$originalUrl")
            list.add("https://gh-proxy.org/$originalUrl")
            list.add("https://gh-proxy.com/$originalUrl")
        }
        return list
    }

    private fun sourceLabelForUrl(url: String): String {
        val host = try { URL(url).host.lowercase(Locale.ROOT) } catch (_: Throwable) { "" }
        return when {
            host == "github.com" || host.endsWith(".githubusercontent.com") -> "GitHub"
            host.isNotEmpty() -> host
            else -> "Mirror"
        }
    }

    private fun parseContentRangeTotal(header: String?): Long? {
        if (header.isNullOrBlank()) return null
        val slash = header.lastIndexOf('/')
        if (slash < 0 || slash + 1 >= header.length) return null
        return header.substring(slash + 1).trim().toLongOrNull()?.takeIf { it > 0L }
    }

    private fun formatSpeed(bytes: Long, elapsedMs: Long): String {
        val secs = (elapsedMs.coerceAtLeast(100L)) / 1000.0
        val bps = bytes / secs
        return when {
            bps >= 1024.0 * 1024.0 -> String.format(Locale.US, "%.1f MB/s", bps / (1024.0 * 1024.0))
            bps >= 1024.0 -> String.format(Locale.US, "%.0f KB/s", bps / 1024.0)
            else -> "${bps.toLong()} B/s"
        }
    }

    private fun probeFastestUpdateSource(candidates: List<String>, userAgent: String): UpdateSourceProbe {
        val winner = AtomicReference<UpdateSourceProbe?>(null)
        val latch = CountDownLatch(1)
        val remaining = AtomicInteger(candidates.size)
        val probeBytes = 256 * 1024

        for (cand in candidates) {
            thread(name = "maam-upd-probe", isDaemon = true) {
                var c: HttpURLConnection? = null
                try {
                    c = openHttpConnection(cand, userAgent, null, 7_000, "bytes=0-${probeBytes - 1}")
                    val code = c.responseCode
                    if (code == HttpURLConnection.HTTP_PARTIAL || code == HttpURLConnection.HTTP_OK) {
                        val supportsRange = code == HttpURLConnection.HTTP_PARTIAL
                        val total = if (supportsRange) {
                            parseContentRangeTotal(c.getHeaderField("Content-Range"))
                        } else {
                            c.contentLengthLong.takeIf { it > 0L }
                        }
                        var readTotal = 0
                        val buf = ByteArray(32 * 1024)
                        c.inputStream.use { inp ->
                            while (readTotal < probeBytes && winner.get() == null) {
                                val n = inp.read(buf)
                                if (n <= 0) break
                                readTotal += n
                            }
                        }
                        if (readTotal >= 32 * 1024 || (total != null && readTotal.toLong() >= total)) {
                            val result = UpdateSourceProbe(cand, supportsRange, total, sourceLabelForUrl(cand))
                            if (winner.compareAndSet(null, result)) {
                                latch.countDown()
                            }
                        }
                    }
                } catch (_: Throwable) {
                } finally {
                    try { c?.disconnect() } catch (_: Throwable) {}
                    if (remaining.decrementAndGet() == 0) {
                        latch.countDown()
                    }
                }
            }
        }
        try {
            latch.await(9, TimeUnit.SECONDS)
        } catch (_: InterruptedException) {
        }
        return winner.get() ?: UpdateSourceProbe(candidates.first(), false, null, sourceLabelForUrl(candidates.first()))
    }

    private fun downloadUpdateFromProbe(
        probe: UpdateSourceProbe,
        userAgent: String,
        partFile: File,
    ): Long {
        if (partFile.exists()) {
            partFile.delete()
        }
        val totalBytes = probe.totalBytes
        if (probe.supportsRange && totalBytes != null && totalBytes >= 4L * 1024L * 1024L) {
            return downloadParallelRangeToFile(probe.url, userAgent, totalBytes, partFile, probe.label)
        }
        return downloadSingleStreamToFile(probe.url, userAgent, partFile, probe.label)
    }

    private fun downloadParallelRangeToFile(
        url: String,
        userAgent: String,
        totalBytes: Long,
        partFile: File,
        label: String,
    ): Long {
        val workers = 4
        RandomAccessFile(partFile, "rw").use { it.setLength(totalBytes) }

        val chunkSize = (totalBytes + workers - 1) / workers
        val downloaded = AtomicLong(0L)
        val cancelled = AtomicBoolean(false)
        val firstError = AtomicReference<Throwable?>(null)
        val startMs = System.currentTimeMillis()
        val lastEmitMs = AtomicLong(0L)
        val threads = mutableListOf<Thread>()

        for (idx in 0 until workers) {
            val rangeStart = idx * chunkSize
            if (rangeStart >= totalBytes) break
            val rangeEnd = minOf(totalBytes - 1, rangeStart + chunkSize - 1)
            val t = thread(name = "maam-upd-part-$idx") {
                var currentPos = rangeStart
                var attempt = 0
                while (currentPos <= rangeEnd && !cancelled.get()) {
                    var c: HttpURLConnection? = null
                    try {
                        c = openHttpConnection(url, userAgent, null, 30_000, "bytes=$currentPos-$rangeEnd")
                        val code = c.responseCode
                        if (code != HttpURLConnection.HTTP_PARTIAL) {
                            throw IllegalStateException("Range HTTP $code")
                        }
                        RandomAccessFile(partFile, "rw").use { raf ->
                            raf.seek(currentPos)
                            c.inputStream.use { inp ->
                                val buf = ByteArray(64 * 1024)
                                while (currentPos <= rangeEnd && !cancelled.get()) {
                                    val remain = (rangeEnd - currentPos + 1).coerceAtMost(buf.size.toLong()).toInt()
                                    val n = inp.read(buf, 0, remain)
                                    if (n <= 0) break
                                    raf.write(buf, 0, n)
                                    currentPos += n
                                    val done = downloaded.addAndGet(n.toLong())
                                    val now = System.currentTimeMillis()
                                    val prev = lastEmitMs.get()
                                    if (now - prev >= 150L && lastEmitMs.compareAndSet(prev, now)) {
                                        val pct = ((done * 100L) / totalBytes).toInt().coerceIn(0, 100)
                                        val spd = formatSpeed(done, now - startMs)
                                        AccountSessionCoordinator.emitUpdateProgress(
                                            stage = "downloading",
                                            downloaded = done,
                                            total = totalBytes,
                                            percent = pct,
                                            message = AccountSessionLanguage.text(
                                                "正在加速下载 ($label · ${workers}线程 · $spd)...",
                                                "Downloading ($label · ${workers}x · $spd)…",
                                            ),
                                        )
                                    }
                                }
                            }
                        }
                        if (currentPos <= rangeEnd && !cancelled.get()) {
                            throw IllegalStateException("分片提前断开")
                        }
                    } catch (e: Throwable) {
                        attempt += 1
                        if (attempt >= 3) {
                            if (firstError.compareAndSet(null, e)) {
                                cancelled.set(true)
                            }
                            return@thread
                        }
                        try { Thread.sleep(400L * attempt) } catch (_: InterruptedException) {}
                    } finally {
                        try { c?.disconnect() } catch (_: Throwable) {}
                    }
                }
            }
            threads.add(t)
        }

        for (t in threads) {
            t.join()
        }
        val err = firstError.get()
        if (err != null) {
            throw err
        }
        val finalSize = downloaded.get()
        if (finalSize != totalBytes) {
            throw IllegalStateException(AccountSessionLanguage.text("分片下载大小不完整", "Incomplete parallel download"))
        }
        return finalSize
    }

    private fun downloadSingleStreamToFile(
        url: String,
        userAgent: String,
        partFile: File,
        label: String,
    ): Long {
        var conn: HttpURLConnection? = null
        try {
            conn = openHttpConnection(url, userAgent, null, 60_000)
            val status = conn.responseCode
            if (status !in 200..299) {
                throw IllegalStateException(AccountSessionLanguage.text("下载更新包失败（HTTP $status）", "Failed to download update (HTTP $status)"))
            }
            val totalBytes = conn.contentLengthLong.takeIf { it > 0L }
            var downloaded = 0L
            val startMs = System.currentTimeMillis()
            var lastEmitTime = 0L
            var lastEmitPercent = -1

            conn.inputStream.use { input ->
                FileOutputStream(partFile).use { output ->
                    val buf = ByteArray(64 * 1024)
                    while (true) {
                        val n = input.read(buf)
                        if (n <= 0) break
                        output.write(buf, 0, n)
                        downloaded += n
                        val pct = totalBytes?.let { ((downloaded * 100L) / it).toInt().coerceIn(0, 100) }
                        val now = System.currentTimeMillis()
                        if (now - lastEmitTime >= 150L || (pct != null && pct != lastEmitPercent)) {
                            lastEmitTime = now
                            if (pct != null) lastEmitPercent = pct
                            val spd = formatSpeed(downloaded, now - startMs)
                            AccountSessionCoordinator.emitUpdateProgress(
                                stage = "downloading",
                                downloaded = downloaded,
                                total = totalBytes,
                                percent = pct,
                                message = AccountSessionLanguage.text(
                                    "正在下载安装包 ($label · $spd)...",
                                    "Downloading installer ($label · $spd)…",
                                ),
                            )
                        }
                    }
                    output.fd.sync()
                }
            }
            return downloaded
        } finally {
            try { conn?.disconnect() } catch (_: Throwable) {}
        }
    }

    private fun openHttpConnection(
        rawUrl: String,
        userAgent: String,
        accept: String?,
        readTimeoutMs: Int,
        rangeHeader: String? = null,
    ): HttpURLConnection {
        var currentUrl = URL(rawUrl)
        if (!currentUrl.protocol.equals("https", ignoreCase = true)) {
            throw IllegalArgumentException(AccountSessionLanguage.text("仅允许 HTTPS 更新地址", "Only HTTPS update URLs are allowed"))
        }
        for (hop in 0 until 10) {
            val conn = (currentUrl.openConnection() as HttpURLConnection).apply {
                connectTimeout = 12_000
                readTimeout = readTimeoutMs
                instanceFollowRedirects = false
                if (userAgent.isNotEmpty()) {
                    setRequestProperty("User-Agent", userAgent)
                }
                if (!accept.isNullOrEmpty()) {
                    setRequestProperty("Accept", accept)
                }
                if (!rangeHeader.isNullOrEmpty()) {
                    setRequestProperty("Range", rangeHeader)
                }
            }
            val code = conn.responseCode
            if (code == HttpURLConnection.HTTP_MOVED_PERM ||
                code == HttpURLConnection.HTTP_MOVED_TEMP ||
                code == HttpURLConnection.HTTP_SEE_OTHER ||
                code == 307 ||
                code == 308
            ) {
                val location = conn.getHeaderField("Location")
                conn.disconnect()
                if (location.isNullOrEmpty()) {
                    throw IllegalStateException(AccountSessionLanguage.text("重定向缺少 Location 头", "Redirect missing Location header"))
                }
                val nextUrl = URL(currentUrl, location)
                if (!nextUrl.protocol.equals("https", ignoreCase = true)) {
                    throw IllegalStateException(AccountSessionLanguage.text("重定向到非 HTTPS 地址已被拒绝", "Redirect to non-HTTPS URL rejected"))
                }
                currentUrl = nextUrl
                continue
            }
            return conn
        }
        throw IllegalStateException(AccountSessionLanguage.text("网络重定向次数过多", "Too many network redirects"))
    }

    @Command
    fun saveDownload(invoke: Invoke) {
        val args = invoke.parseArgs(SaveDownloadArgs::class.java)
        val context = activity.applicationContext
        thread {
            try {
                val mediaCache = File(context.applicationInfo.dataDir, "media_cache").canonicalFile
                val filesMediaCache = File(context.filesDir, "media_cache").canonicalFile
                val staging = File(context.cacheDir, "download_staging").canonicalFile
                val source = File(args.source).canonicalFile
                require(
                    (source.parentFile == mediaCache ||
                        source.parentFile == filesMediaCache ||
                        source.parentFile == staging) && source.isFile
                ) {
                    AccountSessionLanguage.text("缓存文件不存在", "Cached file not found")
                }
                val saved = AndroidDownloads.save(context, args.filename, args.mimeType) { out ->
                    source.inputStream().use { input -> input.copyTo(out) }
                }
                val location = when {
                    saved.inGallery -> "${saved.gallerySubdir ?: "Pictures/Diehao"}/${saved.filename}"
                    saved.publicDownloads -> "Download/${saved.filename}"
                    else -> saved.directory?.resolve(saved.filename)?.absolutePath ?: saved.filename
                }
                invoke.resolve(JSObject().apply { put("location", location) })
            } catch (error: Throwable) {
                invoke.reject(error.message ?: AccountSessionLanguage.text("保存文件失败", "Could not save file"))
            }
        }
    }

    @Command
    fun getDeviceIdentity(invoke: Invoke) {
        val context = activity.applicationContext
        val rawId = try {
            Settings.Secure.getString(context.contentResolver, Settings.Secure.ANDROID_ID)?.trim().orEmpty()
        } catch (_: Throwable) {
            ""
        }
        val deviceId = if (rawId.isNotEmpty() && !rawId.equals("9774d56d682e549c", ignoreCase = true)) {
            val digest = MessageDigest.getInstance("SHA-256")
                .digest("diehao-dev-v1:android:$rawId".toByteArray(Charsets.UTF_8))
                .joinToString("") { "%02x".format(it) }
            "dev_and_${digest.take(24)}"
        } else {
            ""
        }
        val manufacturer = (Build.MANUFACTURER ?: "").trim()
        val model = (Build.MODEL ?: "").trim()
        val rawName = when {
            manufacturer.isEmpty() -> model
            model.isEmpty() -> manufacturer
            model.startsWith(manufacturer, ignoreCase = true) -> model
            else -> "$manufacturer $model"
        }.trim()
        val deviceName = if (rawName.isNotEmpty()) {
            rawName.replaceFirstChar { if (it.isLowerCase()) it.titlecase(Locale.getDefault()) else it.toString() }
        } else {
            "Android"
        }
        val ret = JSObject().apply {
            put("deviceId", deviceId)
            put("deviceName", deviceName)
        }
        invoke.resolve(ret)
    }

    @Command
    fun ensureLocalNetworkPermission(invoke: Invoke) {
        if (Build.VERSION.SDK_INT < 37) {
            invoke.resolve(JSObject().apply { put("granted", true) })
            return
        }
        val permission = "android.permission.ACCESS_LOCAL_NETWORK"
        if (ContextCompat.checkSelfPermission(activity, permission) == PackageManager.PERMISSION_GRANTED) {
            invoke.resolve(JSObject().apply { put("granted", true) })
            return
        }
        val compActivity = activity as? ComponentActivity
        if (compActivity == null) {
            invoke.resolve(JSObject().apply { put("granted", false) })
            return
        }
        activity.runOnUiThread {
            try {
                val key = "maam_lan_perm_${localNetPermSeq.incrementAndGet()}"
                var launcher: ActivityResultLauncher<String>? = null
                launcher = compActivity.activityResultRegistry.register(
                    key,
                    ActivityResultContracts.RequestPermission(),
                ) { granted ->
                    launcher?.unregister()
                    invoke.resolve(JSObject().apply { put("granted", granted) })
                }
                launcher.launch(permission)
            } catch (t: Throwable) {
                invoke.reject(
                    t.message ?: AccountSessionLanguage.text(
                        "请求本地网络权限失败",
                        "Failed to request local network permission",
                    ),
                )
            }
        }
    }

    @Command
    fun scanQrCode(invoke: Invoke) {
        activity.runOnUiThread {
            try {
                QrScannerBridge.setCallback { content, cancelled, error ->
                    if (error != null) {
                        invoke.reject(error)
                    } else {
                        val ret = JSObject().apply {
                            put("content", content ?: "")
                            put("cancelled", cancelled)
                        }
                        invoke.resolve(ret)
                    }
                }
                val intent = Intent(activity, QrScannerActivity::class.java)
                activity.startActivity(intent)
            } catch (t: Throwable) {
                invoke.reject(t.message ?: AccountSessionLanguage.text("无法打开扫码界面", "Could not open the QR scanner"))
            }
        }
    }

    private fun computeSha256Hex(file: File): String {
        val digest = MessageDigest.getInstance("SHA-256")
        FileInputStream(file).use { input ->
            val buf = ByteArray(16 * 1024)
            while (true) {
                val n = input.read(buf)
                if (n <= 0) break
                digest.update(buf, 0, n)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }
}
