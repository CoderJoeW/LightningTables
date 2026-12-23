package com.coderjoe.lightningtables.cli.menus

import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.ByteArrayOutputStream
import java.io.PrintStream

class MainMenuTest {
    private fun runMenu(vararg input: String): String {
        val originalIn = System.`in`
        val originalOut = System.out
        val output = ByteArrayOutputStream()
        try {
            System.setIn(input.joinToString("\n", postfix = "\n").byteInputStream())
            System.setOut(PrintStream(output))
            MainMenu.load()
        } finally {
            System.setIn(originalIn)
            System.setOut(originalOut)
        }
        return output.toString()
    }

    @Test
    fun `unsupported query shows the reason and returns to the menu`() {
        val output = runMenu("1", "SELECT AVG(cost) FROM transactions", "my_table", "4")

        assertTrue(output.contains("Error: Aggregate AVG is not supported"), output)
        assertTrue(output.contains("Exiting."), output)
    }
}
