package us.myong.openhealth.saga.domain

import java.math.BigInteger
import java.security.SecureRandom

@JvmInline
value class SagaId(val value: String) {
    init { require(value.matches(Regex("[0-7][0-9A-HJKMNP-TV-Z]{25}"))) }

    companion object {
        private val random = SecureRandom()
        private const val alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
        fun next(): SagaId {
            val bits = BigInteger.valueOf(System.currentTimeMillis()).shiftLeft(80).or(BigInteger(80, random))
            return SagaId((25 downTo 0).map { alphabet[bits.shiftRight(it * 5).toInt() and 31] }.joinToString(""))
        }
    }
}
