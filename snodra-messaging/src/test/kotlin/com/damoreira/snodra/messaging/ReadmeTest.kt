package com.damoreira.snodra.messaging

import org.junit.jupiter.api.Test
import java.io.File
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * The repository README and the README of every published module follow the shared layout of the Snodra libraries, link
 * only public pages (absolute ones in a module README, which is read outside the repository), name one released version in
 * every install line (scripts/readme-versions.sh rewrites them after a release), and show only Kotlin that CI compiles:
 * every `kotlin` block is a `// snippet:begin <name>` … `// snippet:end` region of an example or a module's tests. Build
 * scripts are fenced `gradle-kotlin-dsl`, which is exempt.
 */
class ReadmeTest {
    @Test
    fun `the repository README follows the library pattern`() {
        val path = root.resolve("README.md")
        val readme = read(path)
        val badges = header(path, readme, "docs/assets/brand/svg/snodra-messaging.svg", 160, "Snodra Messaging (Kotlin)")
        val expected = listOf(
            "$REPOSITORY/actions/workflows/ci.yml",
            "https://img.shields.io/maven-central/v/$GROUP/$CORE",
            "https://img.shields.io/badge/Kotlin-",
            "https://img.shields.io/badge/Spring_Boot-",
            "https://snodra.damoreira.com/docs/",
            "href=\"LICENSE\"",
        )
        assertEquals(expected.size, badges.size, "the README's badges: $badges")
        badges.zip(expected).forEach { (badge, needle) -> assertTrue(needle in badge, "the badge $badge is not $needle") }
        assertEquals(REPOSITORY_SECTIONS, sections(readme), "the README's sections")
        assertTrue(CONTRIBUTING in readme, "the README lacks the Contributing sentence")
        val license = "## License\n\n[Apache-2.0](LICENSE) $COPYRIGHT"
        assertTrue(readme.trimEnd().endsWith(license), "the README does not end with $license")
        assertTrue("https://snodra.damoreira.com/docs/messaging/kotlin/testing/" in readme, "the README does not link the testing page")
    }

    @Test
    fun `every published module has a README in the package pattern`() {
        for (module in modules) {
            val path = root.resolve("$module/README.md")
            assertTrue(path.isFile, "$module has no README.md")
            val readme = read(path)
            val badges = header(path, readme, MASCOT, 120, module)
            assertEquals(3, badges.size, "$module: the badges: $badges")
            assertTrue(
                "href=\"https://central.sonatype.com/artifact/$GROUP/$module\"" in badges[0] &&
                    "src=\"https://img.shields.io/maven-central/v/$GROUP/$module\"" in badges[0],
                "$module: the first badge is not its Maven Central version: ${badges[0]}",
            )
            assertTrue("https://img.shields.io/badge/docs-snodra.damoreira.com" in badges[1], "$module: the second badge is not the docs: ${badges[1]}")
            assertTrue("$REPOSITORY/blob/main/LICENSE" in badges[2], "$module: the third badge is not the license: ${badges[2]}")
            assertEquals(if (module == CORE) CORE_SECTIONS else MODULE_SECTIONS, sections(readme), "$module: the sections")
            assertTrue(CONTRIBUTING in readme, "$module lacks the Contributing sentence")
            val releases = section(readme, "Releases")
            assertTrue(
                '\n' !in releases && "($REPOSITORY#releases)" in releases,
                "$module: Releases is not one line linking $REPOSITORY#releases: $releases",
            )
            val license = "## License\n\n[Apache-2.0]($REPOSITORY/blob/main/LICENSE) $COPYRIGHT"
            assertTrue(readme.trimEnd().endsWith(license), "$module does not end with $license")
        }
    }

    @Test
    fun `README links are public, and absolute in a module README`() {
        for (path in readmes()) {
            // Links in the prose; code blocks and inline code name example hosts.
            val text = prose(read(path)).replace(Regex("`[^`\n]*`"), "")
            val links = Regex("""https?://[^\s)>"'`]+""").findAll(text).map { it.value.trimEnd('.', ',', ';') }.toList()
            assertTrue(links.isNotEmpty(), "$path has no links")
            links.forEach { link -> assertTrue(ALLOWED_PREFIXES.any { link.startsWith(it) }, "$path links to $link") }
        }
        for (module in modules) {
            val text = prose(read(root.resolve("$module/README.md")))
            val relative = listOf(Regex("""]\(([^)]*)\)"""), Regex("""(?:src|href)="([^"]*)""""))
                .flatMap { re -> re.findAll(text).map { it.groupValues[1] } }
                .filterNot { it.startsWith("https://") }
            assertTrue(relative.isEmpty(), "$module's README has relative links: $relative")
        }
    }

    /**
     * Every install line names the same released version, `val snodraVersion = "X.Y.Z"`, and every coordinate of this group
     * takes it from there: the repository README installs every module, a module README at least its own.
     */
    @Test
    fun `every install line names one released version`() {
        val versions = mutableMapOf<String, File>()
        for (path in readmes()) {
            val lines = read(path).lines()
            val declared = lines.filter { it.trimStart().startsWith("val snodraVersion") }
            assertTrue(declared.isNotEmpty(), "$path declares no snodraVersion")
            for (line in declared) {
                val version = VERSION_LINE.matchEntire(line.trim())?.groupValues?.get(1)
                    ?: fail("$path: the install line `$line` is not `val snodraVersion = \"X.Y.Z\"`")
                versions.putIfAbsent(version, path)
            }
            val coordinates = Regex("""$GROUP:([a-z-]+):([^")\s]*)""").findAll(fenced(read(path))).toList()
            for (c in coordinates) {
                assertEquals("\$snodraVersion", c.groupValues[2], "$path: ${c.value} does not take \$snodraVersion")
                assertTrue(c.groupValues[1] in modules, "$path: ${c.groupValues[1]} is not a module this repository publishes")
            }
            val installed = coordinates.map { it.groupValues[1] }.toSet()
            val expected = if (path == root.resolve("README.md")) modules else listOf(path.parentFile.name)
            expected.forEach { assertTrue(it in installed, "$path has no install line for $it") }
        }
        assertEquals(1, versions.size, "the READMEs name different versions: $versions")
    }

    /**
     * Every `kotlin` block is a snippet region: the repository README's and the core module's of the orders example, another
     * module's of the examples or of that module's own tests, all of which CI compiles.
     */
    @Test
    fun `every Kotlin block is a compiled snippet`() {
        val examples = root.resolve("examples").walkTopDown().filter { it.isFile && it.extension == "kt" && "/build/" !in it.path }.toList()
        for (path in readmes()) {
            val module = path.parentFile.takeIf { it != root }?.name
            val sources = when (module) {
                null, CORE -> listOf(root.resolve(ORDERS))
                else -> examples + root.resolve("$module/src/test").walkTopDown().filter { it.isFile && it.extension == "kt" }
            }
            val known = sources.flatMap { snippets(it) }.map { it.trim() }.toSet()
            for (block in kotlinBlocks(read(path))) {
                assertTrue(block.trim() in known, "a Kotlin block of $path is not a snippet region of $sources:\n$block")
            }
        }
        for (path in listOf(root.resolve("README.md"), root.resolve("$CORE/README.md"))) {
            assertTrue(kotlinBlocks(read(path)).size >= 3, "$path shows fewer than three compiled Kotlin blocks")
        }
    }

    /**
     * Every fence names its language, from a short list: `kotlin` (or `kt`) is compiled, the rest is exempt. A fence the
     * list does not know (`java`, `kts`, a typo of `kotlin`) would escape the compiled check, so it fails here.
     */
    @Test
    fun `every code fence names an allowed language`() {
        for (path in readmes()) {
            val text = read(path)
            val tags = fenceTags(text)
            assertTrue(tags.isNotEmpty(), "$path has no code block")
            for (tag in tags) {
                val language = tag.substringBefore(' ')
                assertTrue(language in FENCE_LANGUAGES, "$path has a ```$tag fence: name one of $FENCE_LANGUAGES")
            }
            assertEquals(tags.count { it.substringBefore(' ') in COMPILED }, kotlinBlocks(text).size, "$path: a Kotlin fence is not read")
        }
    }

    /** The repository README's relative links (GitHub resolves them in the repository) point at files that exist. */
    @Test
    fun `the repository README's relative links exist`() {
        val text = prose(read(root.resolve("README.md")))
        val targets = listOf(Regex("""]\(([^)\s]*)\)"""), Regex("""(?:src|href)="([^"]*)""""))
            .flatMap { re -> re.findAll(text).map { it.groupValues[1] } }
            .filterNot { it.startsWith("https://") || it.startsWith("http://") || it.startsWith("#") || it.startsWith("mailto:") }
        assertTrue(targets.isNotEmpty(), "the README has no relative link")
        for (target in targets) {
            val file = root.resolve(target.substringBefore('#'))
            assertTrue(file.exists(), "the README links $target, which is not in the repository")
        }
    }

    private companion object {
        const val GROUP = "com.damoreira.snodra"
        const val CORE = "snodra-messaging"
        const val REPOSITORY = "https://github.com/snodra/snodra-messaging"
        const val MASCOT = "https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg"
        const val CONTRIBUTING = "Branches off `main`, conventional commits, a pull request with a green workflow."
        const val COPYRIGHT = "© 2026 Guilherme D'Amoreira."
        const val ORDERS = "examples/orders-sql/src/main/kotlin/com/damoreira/snodra/examples/orders/OrdersApplication.kt"
        val VERSION_LINE = Regex("""val snodraVersion = "((?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*))"""")

        val REPOSITORY_SECTIONS = listOf(
            "What it is", "Install", "Add-ons", "A message type", "A handler", "An event",
            "Hub notices", "Documentation", "Contributing", "Releases", "License",
        )
        val CORE_SECTIONS = listOf(
            "What it is", "Install", "A message type", "A handler", "An event", "Documentation", "Contributing", "Releases", "License",
        )
        val COMPILED = setOf("kotlin", "kt")
        val FENCE_LANGUAGES = COMPILED + setOf("gradle-kotlin-dsl", "yaml", "xml", "properties", "sh", "bash", "text")
        val MODULE_SECTIONS = listOf("What it is", "Install", "Usage", "Documentation", "Contributing", "Releases", "License")
        val ALLOWED_PREFIXES = listOf(
            "https://snodra.damoreira.com/",
            "https://github.com/snodra/",
            "https://raw.githubusercontent.com/snodra/",
            "https://img.shields.io/",
            "https://central.sonatype.com/",
        )

        /** The repository root: Gradle runs the tests in the module's directory. */
        val root: File = generateSequence(File("").absoluteFile) { it.parentFile }
            .firstOrNull { it.resolve("settings.gradle.kts").isFile && it.resolve(ORDERS).isFile }
            ?: error("no repository root above ${File("").absolutePath}")

        /** The published modules: every directory whose build publishes to Maven. */
        val modules: List<String> = root.listFiles().orEmpty()
            .filter { it.resolve("build.gradle.kts").isFile && "maven-publish" in it.resolve("build.gradle.kts").readText() }
            .map { it.name }
            .sorted()
            .also { check(it.size >= 7) { "only ${it.size} published modules: $it" } }

        fun readmes(): List<File> = listOf(root.resolve("README.md")) + modules.map { root.resolve("$it/README.md") }

        /** The file's text with `\r\n` line ends read as `\n`. */
        fun read(path: File): String = path.readText().replace("\r\n", "\n")

        /** The text outside the fenced code blocks. */
        fun prose(text: String): String {
            var fenced = false
            return text.lines().filter { line ->
                if (line.trimStart().startsWith("```")) {
                    fenced = !fenced
                    false
                } else {
                    !fenced
                }
            }.joinToString("\n")
        }

        /** The text inside the fenced code blocks. */
        fun fenced(text: String): String {
            var inside = false
            return text.lines().filter { line ->
                if (line.trimStart().startsWith("```")) {
                    inside = !inside
                    false
                } else {
                    inside
                }
            }.joinToString("\n")
        }

        /** The `##` headings, in order, outside the code blocks. */
        fun sections(text: String): List<String> = prose(text).lines().filter { it.startsWith("## ") }.map { it.removePrefix("## ") }

        /** The body of the `##` section [name], trimmed. */
        fun section(text: String, name: String): String {
            val after = text.substringAfter("\n## $name\n", missingDelimiterValue = "")
            return after.substringBefore("\n## ").trim()
        }

        /** The info strings of the opening fences of [text], in order (an untagged one is ""). */
        fun fenceTags(text: String): List<String> {
            var inside = false
            val tags = mutableListOf<String>()
            for (line in text.lines()) {
                val trimmed = line.trim()
                if (!trimmed.startsWith("```")) continue
                if (!inside) tags += trimmed.removePrefix("```").trim()
                inside = !inside
            }
            return tags
        }

        /** The contents of the compiled fences of [text] (` ```kotlin ` or ` ```kt `, any info after the language), in order. */
        fun kotlinBlocks(text: String): List<String> =
            Regex("""(?ms)^[ \t]*```(?:kotlin|kt)(?:[ \t][^\n]*)?\n(.*?)^[ \t]*```[ \t]*$""")
                .findAll(text).map { it.groupValues[1] }.toList()

        /** The regions between `// snippet:begin <name>` and `// snippet:end` of [file], each without its begin marker's indentation. */
        fun snippets(file: File): List<String> {
            val out = mutableListOf<String>()
            var current: MutableList<String>? = null
            var indent = ""
            for (line in file.readLines()) {
                val trimmed = line.trim()
                when {
                    trimmed.startsWith("// snippet:begin") -> {
                        current = mutableListOf()
                        indent = line.takeWhile { it == ' ' || it == '\t' }
                    }
                    trimmed == "// snippet:end" -> {
                        current?.let { out += it.joinToString("\n") }
                        current = null
                    }
                    else -> current?.add(line.removePrefix(indent))
                }
            }
            return out
        }

        /** Checks that [text] opens with the shared header block, line by line; returns its badge lines. */
        fun header(path: File, text: String, mascot: String, width: Int, title: String): List<String> {
            val lines = text.lines()
            fun at(i: Int) = lines.getOrNull(i) ?: "<end of file>"
            fun fail(i: Int, want: String): Nothing =
                fail("$path does not open with the shared header block: line ${i + 1} is \"${at(i)}\", want $want")

            val opening = listOf(
                "<p align=\"center\">",
                "  <img alt=\"Snodra Messaging for Kotlin mascot\" src=\"$mascot\" width=\"$width\">",
                "</p>",
                "",
                "<h1 align=\"center\">$title</h1>",
                "",
                "<p align=\"center\">",
            )
            opening.forEachIndexed { i, want -> if (at(i) != want) fail(i, "\"$want\"") }
            var i = opening.size
            val description = i
            while (i < lines.size && at(i).startsWith("  ") && !at(i).startsWith("  <")) i++
            if (i - description !in 1..3) fail(i, "one to three lines of description, then \"</p>\"")
            for (want in listOf("</p>", "", "<p align=\"center\">")) {
                if (at(i) != want) fail(i, "\"$want\"")
                i++
            }
            val badges = mutableListOf<String>()
            while (i < lines.size && at(i).startsWith("  <")) badges += at(i++)
            for (want in listOf("</p>", "", "---", "")) {
                if (at(i) != want) fail(i, "\"$want\"")
                i++
            }
            if (!at(i).startsWith("## ")) fail(i, "the first ## heading")
            return badges
        }
    }
}
