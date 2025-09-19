import os
import subprocess
import tempfile
from typing import Annotated, Dict, List, Literal

from langchain_core.messages import AnyMessage
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.tools import Tool
from langchain_experimental.utilities import PythonREPL
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from pydantic import BaseModel, Field
from rich.console import Console
from rich.panel import Panel
import argparse
from openai import OpenAI

# Configuration
REPL_FUNCTION: Literal["langchain", "native"] = "native"
console = Console()

# Supported languages
SUPPORTED_LANGUAGES = ["python", "r"]

# LM Studio Configuration
LM_STUDIO_URL = "http://localhost:1234/v1"
LM_STUDIO_API_KEY = "lm-studio"

def discover_lm_studio_models():
    """Discover available models from LM Studio server."""
    try:
        client = OpenAI(base_url=LM_STUDIO_URL, api_key=LM_STUDIO_API_KEY)
        response = client.models.list()
        models = []
        for model in response.data:
            models.append({
                "id": model.id,
                "object": model.object,
                "created": model.created,
                "owned_by": model.owned_by
            })
        return models
    except Exception as e:
        console.print(f"[red]Error discovering models: {e}[/red]")
        return []

def get_best_model(custom_model=None):
    """Get the best available model from LM Studio."""
    if custom_model:
        console.print(f"[green]Using custom model: {custom_model}[/green]")
        return custom_model
    
    # Default model
    default_model = "openai/gpt-oss-20"
    console.print(f"[green]Using default model: {default_model}[/green]")
    return default_model

def clean_code(code: str, language: str = "python") -> str:
    """Clean code by fixing common formatting issues."""
    # Replace literal \n with actual newlines
    cleaned = code.replace('\\n', '\n')
    
    # Remove any trailing whitespace from each line
    lines = cleaned.split('\n')
    cleaned_lines = [line.rstrip() for line in lines]
    
    # Remove empty lines at the beginning and end
    while cleaned_lines and not cleaned_lines[0].strip():
        cleaned_lines.pop(0)
    while cleaned_lines and not cleaned_lines[-1].strip():
        cleaned_lines.pop()
    
    return '\n'.join(cleaned_lines)

def clean_python_code(code: str) -> str:
    """Clean Python code by fixing common formatting issues."""
    return clean_code(code, "python")

def clean_r_code(code: str) -> str:
    """Clean R code by fixing common formatting issues."""
    cleaned = clean_code(code, "r")
    
    # R-specific cleaning
    # Remove any R console prompts that might be included
    lines = cleaned.split('\n')
    cleaned_lines = []
    for line in lines:
        # Remove R console prompts like "> " or "+ "
        if line.strip().startswith('> ') or line.strip().startswith('+ '):
            line = line.strip()[2:]  # Remove the prompt
        cleaned_lines.append(line)
    
    return '\n'.join(cleaned_lines)

# Initialize Python REPL
python_repl = PythonREPL()
repl_tool = Tool(
    name="python_repl",
    description="A Python shell. Use this to execute python commands.",
    func=python_repl.run,
)

def execute_r_code(code: str) -> str:
    """Execute R code using R -e command."""
    try:
        # Clean the R code
        cleaned_code = clean_r_code(code)
        
        # Execute using R -e
        process_result = subprocess.run(
            ["R", "-e", cleaned_code],
            capture_output=True,
            text=True,
            check=True,
        )
        return process_result.stdout
    except subprocess.CalledProcessError as e:
        return e.stderr
    except FileNotFoundError:
        return "Error: R is not installed or not in PATH. Please install R to use R language support."

def get_graph_figure(
    app, save_path: str | None = None, background_color: str = "f0f2f6"
):
    from langchain_core.runnables.graph import MermaidDrawMethod
    from PIL import Image
    from io import BytesIO

    image_data = app.get_graph().draw_mermaid_png(
        draw_method=MermaidDrawMethod.API, background_color=background_color
    )

    if save_path:
        with open(save_path, "wb") as f:
            f.write(image_data)

    bytes_io = BytesIO(image_data)
    image = Image.open(bytes_io)

    return image

# State Models
class REPLState(BaseModel):
    """State for the REPL execution process."""

    action: Literal["continue", "complete"] = Field(default="continue")
    messages: Annotated[List[AnyMessage], add_messages] = Field(default_factory=list)
    code_history: List[str] = Field(default_factory=list)
    code_to_execute: str = Field(default="")
    last_execution_result: str | None = None
    error: str | None = None
    goal: str | None = None
    final_answer: str | None = None
    language: Literal["python", "r"] = Field(default="python")


class REPLDecision(BaseModel):
    """Decision on whether to continue execution or complete."""

    action: Literal["continue", "complete"]
    rationale: str


class CodeGeneration(BaseModel):
    """Generated code and explanation."""

    code: str
    explanation: str


class FinalSynthesis(BaseModel):
    """Final answer and explanation."""

    answer: str
    explanation: str


def create_repl_graph(custom_model=None, language="python"):
    """Creates and returns a compiled REPL execution graph."""
    # Discover and use the best available model from LM Studio
    model_name = get_best_model(custom_model)
    
    console.print(f"[blue]Initializing LangGraph with LM Studio model: {model_name}[/blue]")
    console.print(f"[blue]Language: {language.upper()}[/blue]")
    
    llm = ChatOpenAI(
        model=model_name,
        api_key=LM_STUDIO_API_KEY,
        base_url=LM_STUDIO_URL,
        temperature=0.7,  # Add temperature for more natural responses
    )

    builder = StateGraph(REPLState)

    # Define nodes
    def decide_action(state: REPLState) -> Dict:
        """Decide whether to continue execution or complete."""
        console.print(
            Panel(
                f"[bold blue]Goal: {state.goal}\n"
                f"Last Result: {state.last_execution_result or 'No execution yet'}\n"
                f"Steps: {len(state.code_history)}",
                title="Decision Phase",
                border_style="blue",
            )
        )

        prompt = ChatPromptTemplate.from_messages(
            [
                (
                    "system",
                    """You are a Python coding assistant that decides whether the goal has been achieved.
Choose 'complete' only if the goal is achieved, execution was successful, and output shows expected results.
Choose 'continue' if the goal hasn't been achieved, there were errors, or more calculations are needed.""",
                ),
                (
                    "human",
                    "Goal: {goal}\n\nCurrent state:\nLast result: {last_result}\nHistory:\n{code_history}\n\nShould we continue or complete?",
                ),
            ]
        )

        chain = prompt | llm.with_structured_output(REPLDecision)
        result = chain.invoke(
            {
                "goal": state.goal,
                "last_result": state.last_execution_result or "No execution yet",
                "code_history": "\n".join(
                    f"Step {i + 1}:\n{code}"
                    for i, code in enumerate(state.code_history)
                )
                if state.code_history
                else "No code executed yet",
            }
        )

        console.print(
            Panel(
                f"[yellow]Decision:[/yellow] {result.action}\n"
                f"[yellow]Rationale:[/yellow] {result.rationale}",
                title="Decision Result",
                border_style="blue",
            )
        )

        return {"action": result.action}

    def generate_code(state: REPLState) -> Dict:
        """Generate code to address the goal."""
        console.print(
            Panel(
                f"[bold yellow]Goal: {state.goal}\n"
                f"Language: {state.language.upper()}\n"
                f"Previous: {state.last_execution_result or 'No previous execution'}",
                title="Code Generation",
                border_style="yellow",
            )
        )

        # Language-specific system prompts
        if state.language == "r":
            system_prompt = """Generate complete, self-contained R code to achieve the goal.
Code must be complete, handle errors, and include clear print statements.
Use R syntax and functions. For output, use print() or cat() functions.
IMPORTANT: Use actual newlines in your code, not literal \\n characters.
Each line of code should be on a separate line."""
        else:  # python
            system_prompt = """Generate complete, self-contained Python code to achieve the goal.
Code must be complete, handle errors, and include clear print statements.
IMPORTANT: Use actual newlines in your code, not literal \\n characters.
Each line of code should be on a separate line."""

        prompt = ChatPromptTemplate.from_messages(
            [
                ("system", system_prompt),
                ("human", "Goal: {goal}\n\nPrevious result: {last_result}"),
            ]
        )

        chain = prompt | llm.with_structured_output(CodeGeneration)
        result = chain.invoke(
            {
                "goal": state.goal,
                "last_result": state.last_execution_result or "No previous execution",
            }
        )

        console.print(
            Panel(
                f"[yellow]Explanation:[/yellow] {result.explanation}\n\n"
                f"[yellow]Generated {state.language.upper()} Code:[/yellow]\n{result.code}",
                title="Generation Result",
                border_style="yellow",
            )
        )

        return {"code_to_execute": result.code}

    def execute_code(state: REPLState) -> Dict:
        """Execute code in the REPL."""
        # Clean up the code by fixing formatting issues
        if state.language == "r":
            cleaned_code = clean_r_code(state.code_to_execute)
        else:
            cleaned_code = clean_python_code(state.code_to_execute)
        
        console.print(
            Panel(
                f"[yellow]Executing {state.language.upper()}:[/yellow]\n{cleaned_code}",
                title="Execution",
                border_style="green",
            )
        )

        try:
            if state.language == "r":
                # Execute R code
                result = execute_r_code(cleaned_code)
            else:
                # Execute Python code
                if REPL_FUNCTION == "langchain":
                    result = repl_tool.run(cleaned_code)
                else:
                    with tempfile.NamedTemporaryFile(
                        mode="w", suffix=".py", delete=False
                    ) as tmp_file:
                        tmp_file.write(cleaned_code)
                        temp_file_name = tmp_file.name

                    try:
                        process_result = subprocess.run(
                            ["python", temp_file_name],
                            capture_output=True,
                            text=True,
                            check=True,
                        )
                        result = process_result.stdout
                    except subprocess.CalledProcessError as e:
                        result = e.stderr
                    finally:
                        os.remove(temp_file_name)

            console.print(
                Panel(
                    f"[green]Output:[/green]\n{result}",
                    title="Execution Result",
                    border_style="green",
                )
            )
            return {
                "last_execution_result": result,
                "code_history": state.code_history + [cleaned_code],
                "error": None,
            }
        except Exception as e:
            console.print(
                Panel(
                    f"[red]Error:[/red]\n{str(e)}",
                    title="Execution Failed",
                    border_style="red",
                )
            )
            return {
                "last_execution_result": None,
                "code_history": state.code_history + [cleaned_code],
                "error": str(e),
            }

    def synthesize_answer(state: REPLState) -> Dict:
        """Generate final answer based on execution results."""
        execution_history = []
        for i, code in enumerate(state.code_history):
            execution_history.extend(
                [
                    f"Step {i + 1}:",
                    f"Code:\n{code}",
                    f"Result: {state.last_execution_result}"
                    if i == len(state.code_history) - 1
                    else "",
                    "",
                ]
            )

        prompt = ChatPromptTemplate.from_messages(
            [
                (
                    "system",
                    """Create a clear, concise answer focusing on WHAT was calculated/computed.
Start with the exact output that answers the query. Be specific and show the actual result.""",
                ),
                (
                    "human",
                    """Goal: {input_goal}
Execution History:
{execution_history}
Final Result: {final_result}""",
                ),
            ]
        )

        chain = prompt | llm.with_structured_output(FinalSynthesis)
        result = chain.invoke(
            {
                "input_goal": state.goal,
                "execution_history": "\n".join(execution_history),
                "final_result": state.last_execution_result,
            }
        )

        console.print(
            Panel(
                f"[yellow]Answer:[/yellow] {result.answer}\n\n"
                f"[yellow]Explanation:[/yellow] {result.explanation}",
                title="Final Result",
                border_style="purple",
            )
        )

        return {"final_answer": result.answer}

    # Add nodes and edges
    builder.add_node("decide_action", decide_action)
    builder.add_node("generate_code", generate_code)
    builder.add_node("execute_code", execute_code)
    builder.add_node("synthesize_answer", synthesize_answer)

    builder.add_edge(START, "decide_action")
    builder.add_conditional_edges(
        "decide_action",
        lambda state, config: state.action,
        {"continue": "generate_code", "complete": "synthesize_answer"},
    )
    builder.add_edge("generate_code", "execute_code")
    builder.add_edge("execute_code", "decide_action")
    builder.add_edge("synthesize_answer", END)

    return builder.compile()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Execute a coding task using LangGraph with LM Studio")
    parser.add_argument(
        "goal", 
        nargs='?',
        default="Calculate the square root of 1.578",
        help="The programming task to execute"
    )
    parser.add_argument(
        "--model",
        help="Specific model name to use (overrides auto-discovery)"
    )
    parser.add_argument(
        "--language",
        choices=SUPPORTED_LANGUAGES,
        default="python",
        help="Programming language to use (default: python)"
    )
    parser.add_argument(
        "--lm-studio-url",
        default="http://localhost:1234/v1",
        help="LM Studio server URL (default: http://localhost:1234/v1)"
    )
    parser.add_argument(
        "--list-models",
        action="store_true",
        help="List available models in LM Studio and exit"
    )
    args = parser.parse_args()
    
    # Update global configuration if custom URL provided
    if args.lm_studio_url != "http://localhost:1234/v1":
        # Update the global LM_STUDIO_URL
        globals()['LM_STUDIO_URL'] = args.lm_studio_url
        console.print(f"[blue]Using custom LM Studio URL: {args.lm_studio_url}[/blue]")
    
    # Handle list models option
    if args.list_models:
        console.print("[blue]Discovering available models in LM Studio...[/blue]")
        models = discover_lm_studio_models()
        if models:
            console.print(f"[green]Found {len(models)} model(s):[/green]")
            for i, model in enumerate(models, 1):
                console.print(f"  {i}. {model['id']} (owned by: {model['owned_by']})")
        else:
            console.print("[red]No models found or error connecting to LM Studio[/red]")
            console.print("[yellow]Make sure LM Studio is running with a model loaded[/yellow]")
        exit(0)
    
    console.print(
        Panel(f"Goal: {args.goal}\nLanguage: {args.language.upper()}", title="LangGraph Code Generator (LM Studio)", border_style="purple")
    )

    graph = create_repl_graph(custom_model=args.model, language=args.language)
    # Save the graph figure
    get_graph_figure(graph, "workflow_graph.png")

    result = graph.invoke(REPLState(goal=args.goal, language=args.language))


