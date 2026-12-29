package us.myong.openhealth.saga.domain

enum class Phase { RUNNING, COMPLETED, COMPENSATING, COMPENSATED, REVIEW }
