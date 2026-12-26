package com.hoopcarpool.fluxy

import androidx.lifecycle.ViewModelProvider
import androidx.lifecycle.viewmodel.initializer
import androidx.lifecycle.viewmodel.viewModelFactory
import com.hoopcarpool.fluxy.LoginViewModel.LoginSideEffect
import com.hoopcarpool.fluxy.LoginViewModel.LoginSideEffect.GoHome
import com.hoopcarpool.fluxy.LoginViewModel.LoginSideEffect.LoginError
import com.hoopcarpool.fluxy.LoginViewModel.LoginViewState
import com.hoopcarpool.viewmodel.SideEffect
import com.hoopcarpool.viewmodel.android.FluxyAndroidViewModel
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch

/**
 * Created by Daniel S on 10/10/2020.
 */
class LoginViewModel(
    private val dispatcher: Dispatcher,
    private val loginStore: LoginStore,
    private val accountStore: AccountStore,
    private val loginController: LoginController,
    private val accountController: AccountController,
    mainDispatcher: CoroutineDispatcher = Dispatchers.Main.immediate,
    ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) : FluxyAndroidViewModel<LoginViewState, LoginSideEffect>(
    initialState = LoginViewState(),
    mainDispatcher = mainDispatcher,
    ioDispatcher = ioDispatcher
) {

    private var loginJob: Job? = null
    private var loginRequestId = 0

    fun doLogin(username: String, password: String) {
        val requestId = ++loginRequestId
        loginJob?.cancel()
        postState(LoginViewState(loading = true))

        loginJob = viewModelScope.launch {
            SequenceBuilder()
                .next(
                    origin = {
                        dispatcher.dispatch(LoginAction(username, password))
                        val result = loginController.doLogin(username, password)
                        if (requestId != loginRequestId) {
                            return@next ConcludedResult.Failure<String>(
                                Exception("Login request cancelled")
                            )
                        }
                        dispatcher.dispatch(LoginResultAction(result))
                        loginStore.onConcluded { it.loginResult }
                    },
                    onSuccess = {
                        if (requestId == loginRequestId) {
                            dispatcher.dispatch(LoadAccountAction(username))
                        }
                    },
                    onFailure = {
                        if (requestId == loginRequestId) {
                            publishSideEffect(LoginError(it.exception))
                        }
                    }
                )
                .next(
                    origin = {
                        if (requestId != loginRequestId) {
                            return@next ConcludedResult.Failure<Account>(
                                Exception("Login request cancelled")
                            )
                        }
                        val result = accountController.fetchAccount(username)
                        if (requestId != loginRequestId) {
                            return@next ConcludedResult.Failure<Account>(
                                Exception("Login request cancelled")
                            )
                        }
                        dispatcher.dispatch(LoadAccountResultAction(result))
                        accountStore.onConcluded { it.accountResult }
                    },
                    onSuccess = {
                        if (requestId == loginRequestId) {
                            publishSideEffect(GoHome())
                        }
                    },
                    onFailure = {
                        if (requestId == loginRequestId) {
                            publishSideEffect(LoginError(it.exception))
                        }
                    }
                )
                .onFinally {
                    if (requestId == loginRequestId) {
                        postState(LoginViewState(loading = false))
                    }
                }
                .build()
        }
    }

    companion object {
        fun factory(
            dispatcher: Dispatcher,
            loginStore: LoginStore,
            accountStore: AccountStore,
            loginController: LoginController,
            accountController: AccountController
        ): ViewModelProvider.Factory = viewModelFactory {
            initializer {
                LoginViewModel(
                    dispatcher = dispatcher,
                    loginStore = loginStore,
                    accountStore = accountStore,
                    loginController = loginController,
                    accountController = accountController
                )
            }
        }
    }

    data class LoginViewState(val loading: Boolean = false)

    sealed class LoginSideEffect : SideEffect {
        class GoHome : LoginSideEffect()
        class LoginError(val exception: Throwable?) : LoginSideEffect()
    }
}
